// Command aq is a small command-line client for the agent-queue server.
//
// It provides publish, subscribe, ack, describe, list, create, trim, clear,
// reset and ping subcommands. Run "aq --help" or "aq <command> --help" for details.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"agent-queue/client"
	v1 "agent-queue/gen/agentqueue/v1"
	"agent-queue/gen/agentqueue/v1/v1connect"
)

// defaultAddr is the queue server address used when --addr is not given.
const defaultAddr = "http://127.0.0.1:9090"

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// run dispatches args to a subcommand and returns the process exit code: 0 on
// success, 1 on a runtime error, 2 on a usage error.
func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	root := new_flag_set("aq", stderr)
	addr := root.String("addr", defaultAddr, "queue server base URL")
	root.Usage = func() { print_root_usage(root.Output()) }

	if err := root.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	rest := root.Args()
	if len(rest) == 0 {
		print_root_usage(stderr)
		return 2
	}

	command, commandArgs := rest[0], rest[1:]
	switch command {
	case "publish":
		return cmd_publish(commandArgs, *addr, stdin, stdout, stderr)
	case "subscribe":
		return cmd_subscribe(commandArgs, *addr, stdout, stderr)
	case "ack":
		return cmd_ack(commandArgs, *addr, stdout, stderr)
	case "describe":
		return cmd_describe(commandArgs, *addr, stdout, stderr)
	case "list":
		return cmd_list(commandArgs, *addr, stdout, stderr)
	case "create":
		return cmd_create(commandArgs, *addr, stdout, stderr)
	case "trim":
		return cmd_trim(commandArgs, *addr, stdout, stderr)
	case "clear":
		return cmd_clear(commandArgs, *addr, stdout, stderr)
	case "reset":
		return cmd_reset(commandArgs, *addr, stdout, stderr)
	case "ping":
		return cmd_ping(commandArgs, *addr, stdout, stderr)
	case "help":
		print_root_usage(root.Output())
		return 0
	default:
		fmt.Fprintf(stderr, "aq: unknown command %q\n\n", command)
		print_root_usage(stderr)
		return 2
	}
}

func print_root_usage(w io.Writer) {
	fmt.Fprint(w, `aq is a command-line client for the agent-queue server.

Usage:
  aq [--addr URL] <command> [flags]

Commands:
  publish     Publish a token (--text) or one token per line of stdin
  subscribe   Stream tokens from a channel, resuming automatically after drops
  ack         Record a consumer's highest processed offset
  describe    Show a channel's offsets and retention configuration
  list        List channels
  create      Create a channel with optional retention limits
  trim        Drop retained tokens below an offset
  clear       Drop all retained tokens in a channel
  reset       Reset a channel to empty and restart offsets at 1
  ping        Check the server health endpoint (/healthz)

Global flags:
  --addr URL   queue server base URL (default "http://127.0.0.1:9090")

Run "aq <command> --help" for the flags of a command.
`)
}

// --- global helpers ------------------------------------------------------

func new_flag_set(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

// parse_flags parses args and reports the run() exit code and whether parsing
// succeeded. --help returns code 0 without running the command.
func parse_flags(fs *flag.FlagSet, args []string) (code int, ok bool) {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0, false
		}
		return 2, false
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(fs.Output(), "aq: unexpected argument %q\n\n", fs.Arg(0))
		fs.Usage()
		return 2, false
	}
	return 0, true
}

func usage_error(fs *flag.FlagSet, format string, args ...any) int {
	fmt.Fprintf(fs.Output(), "aq: "+format+"\n\n", args...)
	fs.Usage()
	return 2
}

func fail(stderr io.Writer, format string, args ...any) int {
	fmt.Fprintf(stderr, "aq: "+format+"\n", args...)
	return 1
}

// signal_context returns a context canceled by Ctrl-C or SIGTERM.
func signal_context() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func new_service_client(addr string) v1connect.QueueServiceClient {
	return client.Dial(http.DefaultClient, addr)
}

// metadataFlag collects repeated --metadata KEY=VALUE flags.
type metadataFlag map[string]string

func (m *metadataFlag) String() string {
	if m == nil || len(*m) == 0 {
		return ""
	}
	keys := make([]string, 0, len(*m))
	for key := range *m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	pairs := make([]string, 0, len(keys))
	for _, key := range keys {
		pairs = append(pairs, key+"="+(*m)[key])
	}
	return strings.Join(pairs, ",")
}

func (m *metadataFlag) Set(value string) error {
	key, val, ok := strings.Cut(value, "=")
	if !ok || key == "" {
		return fmt.Errorf("metadata must be KEY=VALUE, got %q", value)
	}
	if *m == nil {
		*m = metadataFlag{}
	}
	(*m)[key] = val
	return nil
}

func (m metadataFlag) to_map() map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for key, value := range m {
		out[key] = value
	}
	return out
}

// --- publish -------------------------------------------------------------

func cmd_publish(args []string, rootAddr string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := new_flag_set("aq publish", stderr)
	addr := fs.String("addr", rootAddr, "queue server base URL")
	channel := fs.String("channel", "", "channel name (required)")
	text := fs.String("text", "", "single token payload; when unset, every line of stdin becomes one token")
	idempotencyKey := fs.String("idempotency-key", "", "deduplicate retries with a stable key (single token only)")
	var metadata metadataFlag
	fs.Var(&metadata, "metadata", "token metadata as KEY=VALUE (repeatable)")
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), `Usage:
  aq publish --channel NAME [--text PAYLOAD] [--idempotency-key KEY]
             [--metadata KEY=VALUE]... [--addr URL]

Appends tokens to a channel, creating it with server defaults when needed.

With --text exactly one token is published. Without --text, every line read
from stdin becomes one token (the trailing newline is stripped). The assigned
offsets are printed as "offset: N" lines; a deduplicated publish also prints
"duplicate: true".

Flags:
`)
		fs.PrintDefaults()
	}
	if code, ok := parse_flags(fs, args); !ok {
		return code
	}
	if *channel == "" {
		return usage_error(fs, "publish: --channel is required")
	}

	tokens, err := collect_publish_inputs(fs, *text, *idempotencyKey, metadata.to_map(), stdin)
	if err != nil {
		return fail(stderr, "publish: %v", err)
	}
	if len(tokens) == 0 {
		fmt.Fprintln(stderr, "aq publish: no tokens to publish (empty stdin and no --text)")
		return 0
	}

	ctx, stop := signal_context()
	defer stop()
	svc := new_service_client(*addr)
	for _, token := range tokens {
		resp, err := svc.Publish(ctx, &v1.PublishRequest{Channel: *channel, Token: token})
		if err != nil {
			return fail(stderr, "publish: %v", err)
		}
		fmt.Fprintf(stdout, "offset: %d\n", resp.GetOffset())
		if resp.GetDuplicate() {
			fmt.Fprintln(stdout, "duplicate: true")
		}
	}
	return 0
}

// collect_publish_inputs turns --text or stdin lines into token inputs.
func collect_publish_inputs(fs *flag.FlagSet, text, idempotencyKey string, metadata map[string]string, stdin io.Reader) ([]*v1.TokenInput, error) {
	textSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "text" {
			textSet = true
		}
	})
	if textSet {
		return []*v1.TokenInput{{
			Payload:        []byte(text),
			IdempotencyKey: idempotencyKey,
			Metadata:       metadata,
		}}, nil
	}

	lines, err := read_lines(stdin)
	if err != nil {
		return nil, err
	}
	if len(lines) > 1 && idempotencyKey != "" {
		return nil, fmt.Errorf("--idempotency-key identifies a single token, but stdin contained %d lines; pass --text instead", len(lines))
	}
	tokens := make([]*v1.TokenInput, 0, len(lines))
	for _, line := range lines {
		tokens = append(tokens, &v1.TokenInput{
			Payload:        []byte(line),
			IdempotencyKey: idempotencyKey,
			Metadata:       metadata,
		})
	}
	return tokens, nil
}

func read_lines(r io.Reader) ([]string, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	var lines []string
	for scanner.Scan() {
		lines = append(lines, strings.TrimSuffix(scanner.Text(), "\r"))
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read stdin: %w", err)
	}
	return lines, nil
}

// --- subscribe -----------------------------------------------------------

func cmd_subscribe(args []string, rootAddr string, stdout, stderr io.Writer) int {
	fs := new_flag_set("aq subscribe", stderr)
	addr := fs.String("addr", rootAddr, "queue server base URL")
	channel := fs.String("channel", "", "channel name (required)")
	consumerID := fs.String("consumer-id", "", "stable consumer id; enables acknowledgement and server-side resume")
	from := fs.Uint64("from", 0, "inclusive start offset (0 = server decides from ack state or earliest retained)")
	dropAfter := fs.Int("drop-after", 0, "demo aid: drop the stream after N tokens and reconnect (0 = off)")
	maxBatch := fs.Uint64("max-batch", 0, "maximum tokens per batch (0 = server default)")
	quiet := fs.Bool("quiet", false, "suppress per-token output on stdout")
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), `Usage:
  aq subscribe --channel NAME [--consumer-id ID] [--from OFFSET]
               [--drop-after N] [--max-batch N] [--quiet] [--addr URL]

Streams tokens from a channel as "[offset] payload" lines on stdout. Connection
events (opened, cursor expired, reconnects) are printed on stderr. Runs until
Ctrl-C.

With --consumer-id the subscriber acknowledges handled batches, so a restarted
CLI resumes from the server-side acknowledgement state. --drop-after N is a
demo aid: after N delivered tokens the stream is deliberately dropped and
reconnected through the normal retry path, demonstrating gap-free resume.

Flags:
`)
		fs.PrintDefaults()
	}
	if code, ok := parse_flags(fs, args); !ok {
		return code
	}
	if *channel == "" {
		return usage_error(fs, "subscribe: --channel is required")
	}
	if *dropAfter < 0 {
		return usage_error(fs, "subscribe: --drop-after must not be negative")
	}
	if *maxBatch > math.MaxUint32 {
		return usage_error(fs, "subscribe: --max-batch is too large")
	}

	cfg := client.Config{
		Channel:           *channel,
		ConsumerID:        *consumerID,
		FromOffset:        *from,
		MaxBatch:          uint32(*maxBatch),
		SimulateDropAfter: *dropAfter,
		OnOpened: func(opened *v1.SubscribeOpened) {
			fmt.Fprintf(stderr,
				"opened: channel=%s resume_from=%d earliest_offset=%d latest_offset=%d acked_offset=%d truncated=%t\n",
				opened.GetChannel(), opened.GetResumeFrom(), opened.GetEarliestOffset(),
				opened.GetLatestOffset(), opened.GetAckedOffset(), opened.GetTruncated())
		},
		OnCursorExpired: func(expired *v1.CursorExpired) {
			fmt.Fprintf(stderr,
				"cursor_expired: requested_from=%d earliest_offset=%d skipped=%d\n",
				expired.GetRequestedFrom(), expired.GetEarliestOffset(), expired.GetSkipped())
		},
		OnReconnect: func(attempt int, err error, nextOffset uint64) {
			fmt.Fprintf(stderr, "reconnecting: attempt=%d next_offset=%d error=%v\n", attempt, nextOffset, err)
		},
	}

	subscriber := client.NewSubscriber(client.NewAPI(new_service_client(*addr)), cfg)
	ctx, stop := signal_context()
	defer stop()

	fmt.Fprintf(stderr, "subscribing: channel=%s consumer_id=%s from=%d\n", *channel, *consumerID, *from)

	var (
		tokensSeen int
		lastOffset uint64
	)
	handler := func(_ context.Context, tokens []*v1.Token) error {
		for _, token := range tokens {
			tokensSeen++
			lastOffset = token.GetOffset()
			if !*quiet {
				fmt.Fprintf(stdout, "[%d] %s\n", token.GetOffset(), string(token.GetPayload()))
			}
		}
		return nil
	}

	err := subscriber.Run(ctx, handler)
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		fmt.Fprintf(stderr, "stopped: tokens=%d last_offset=%d\n", tokensSeen, lastOffset)
		return 0
	}
	return fail(stderr, "subscribe: %v", err)
}

// --- ack -----------------------------------------------------------------

func cmd_ack(args []string, rootAddr string, stdout, stderr io.Writer) int {
	fs := new_flag_set("aq ack", stderr)
	addr := fs.String("addr", rootAddr, "queue server base URL")
	channel := fs.String("channel", "", "channel name (required)")
	consumerID := fs.String("consumer-id", "", "consumer id (required)")
	offset := fs.Uint64("offset", 0, "highest fully processed offset (required, > 0)")
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), `Usage:
  aq ack --channel NAME --consumer-id ID --offset N [--addr URL]

Records N as the highest fully processed offset for the consumer. The server
keeps the maximum acknowledged offset, so retries are safe.

Flags:
`)
		fs.PrintDefaults()
	}
	if code, ok := parse_flags(fs, args); !ok {
		return code
	}
	switch {
	case *channel == "":
		return usage_error(fs, "ack: --channel is required")
	case *consumerID == "":
		return usage_error(fs, "ack: --consumer-id is required")
	case *offset == 0:
		return usage_error(fs, "ack: --offset is required and must be greater than 0")
	}

	ctx, stop := signal_context()
	defer stop()
	resp, err := new_service_client(*addr).Ack(ctx, &v1.AckRequest{
		Channel:    *channel,
		ConsumerId: *consumerID,
		Offset:     *offset,
	})
	if err != nil {
		return fail(stderr, "ack: %v", err)
	}
	fmt.Fprintf(stdout, "acked_offset: %d\n", resp.GetAckedOffset())
	return 0
}

// --- describe ------------------------------------------------------------

func cmd_describe(args []string, rootAddr string, stdout, stderr io.Writer) int {
	fs := new_flag_set("aq describe", stderr)
	addr := fs.String("addr", rootAddr, "queue server base URL")
	channel := fs.String("channel", "", "channel name (required)")
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), `Usage:
  aq describe --channel NAME [--addr URL]

Shows a channel's retained offset range, consumer count, and retention policy.

Flags:
`)
		fs.PrintDefaults()
	}
	if code, ok := parse_flags(fs, args); !ok {
		return code
	}
	if *channel == "" {
		return usage_error(fs, "describe: --channel is required")
	}

	ctx, stop := signal_context()
	defer stop()
	resp, err := new_service_client(*addr).DescribeChannel(ctx, &v1.DescribeChannelRequest{Channel: *channel})
	if err != nil {
		return fail(stderr, "describe: %v", err)
	}
	print_channel(stdout, resp.GetChannel())
	return 0
}

// --- list ----------------------------------------------------------------

func cmd_list(args []string, rootAddr string, stdout, stderr io.Writer) int {
	fs := new_flag_set("aq list", stderr)
	addr := fs.String("addr", rootAddr, "queue server base URL")
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), `Usage:
  aq list [--addr URL]

Lists every live channel with its offsets, consumer count, and retention.

Flags:
`)
		fs.PrintDefaults()
	}
	if code, ok := parse_flags(fs, args); !ok {
		return code
	}

	ctx, stop := signal_context()
	defer stop()
	resp, err := new_service_client(*addr).ListChannels(ctx, &v1.ListChannelsRequest{})
	if err != nil {
		return fail(stderr, "list: %v", err)
	}
	channels := resp.GetChannels()
	if len(channels) == 0 {
		fmt.Fprintln(stdout, "no channels")
		return 0
	}

	table := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(table, "CHANNEL\tEARLIEST\tLATEST\tCOUNT\tCONSUMERS\tMAX_MESSAGES\tTTL")
	for _, channel := range channels {
		cfg := channel.GetConfig()
		fmt.Fprintf(table, "%s\t%d\t%d\t%d\t%d\t%d\t%s\n",
			channel.GetChannel(),
			channel.GetEarliestOffset(),
			channel.GetLatestOffset(),
			channel.GetCount(),
			channel.GetConsumerCount(),
			cfg.GetMaxMessages(),
			format_ttl(cfg.GetTtlSeconds()),
		)
	}
	if err := table.Flush(); err != nil {
		return fail(stderr, "list: %v", err)
	}
	return 0
}

// --- create --------------------------------------------------------------

func cmd_create(args []string, rootAddr string, stdout, stderr io.Writer) int {
	fs := new_flag_set("aq create", stderr)
	addr := fs.String("addr", rootAddr, "queue server base URL")
	channel := fs.String("channel", "", "channel name (required)")
	maxMessages := fs.Uint64("max-messages", 0, "maximum retained tokens (0 = server default, unlimited on the server)")
	ttl := fs.Duration("ttl", 0, "maximum token age, e.g. 30m (0 = server default, no expiry)")
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), `Usage:
  aq create --channel NAME [--max-messages N] [--ttl DURATION] [--addr URL]

Creates a channel with an explicit retention policy. Omitted limits use the
server defaults.

Flags:
`)
		fs.PrintDefaults()
	}
	if code, ok := parse_flags(fs, args); !ok {
		return code
	}
	switch {
	case *channel == "":
		return usage_error(fs, "create: --channel is required")
	case *ttl < 0:
		return usage_error(fs, "create: --ttl must not be negative")
	case *ttl > 0 && *ttl < time.Second:
		return usage_error(fs, "create: --ttl must be at least 1s")
	case *maxMessages > math.MaxUint32:
		return usage_error(fs, "create: --max-messages is too large")
	}

	req := &v1.CreateChannelRequest{Channel: *channel}
	if *maxMessages > 0 || *ttl > 0 {
		req.Config = &v1.ChannelConfig{
			MaxMessages: uint32(*maxMessages),
			TtlSeconds:  int64(*ttl / time.Second),
		}
	}

	ctx, stop := signal_context()
	defer stop()
	resp, err := new_service_client(*addr).CreateChannel(ctx, req)
	if err != nil {
		return fail(stderr, "create: %v", err)
	}
	print_channel(stdout, resp.GetChannel())
	return 0
}

// --- trim ----------------------------------------------------------------

func cmd_trim(args []string, rootAddr string, stdout, stderr io.Writer) int {
	fs := new_flag_set("aq trim", stderr)
	addr := fs.String("addr", rootAddr, "queue server base URL")
	channel := fs.String("channel", "", "channel name (required)")
	before := fs.Uint64("before", 0, "drop retained tokens with offset < N (required, > 0)")
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), `Usage:
  aq trim --channel NAME --before N [--addr URL]

Drops all retained tokens with offset below N and prints the new earliest
retained offset and the number of removed tokens.

Flags:
`)
		fs.PrintDefaults()
	}
	if code, ok := parse_flags(fs, args); !ok {
		return code
	}
	switch {
	case *channel == "":
		return usage_error(fs, "trim: --channel is required")
	case *before == 0:
		return usage_error(fs, "trim: --before is required and must be greater than 0")
	}

	ctx, stop := signal_context()
	defer stop()
	resp, err := new_service_client(*addr).Trim(ctx, &v1.TrimRequest{Channel: *channel, BeforeOffset: *before})
	if err != nil {
		return fail(stderr, "trim: %v", err)
	}
	fmt.Fprintf(stdout, "earliest_offset: %d\n", resp.GetEarliestOffset())
	fmt.Fprintf(stdout, "trimmed: %d\n", resp.GetTrimmed())
	return 0
}

// --- clear ----------------------------------------------------------------

func cmd_clear(args []string, rootAddr string, stdout, stderr io.Writer) int {
	fs := new_flag_set("aq clear", stderr)
	addr := fs.String("addr", rootAddr, "queue server base URL")
	channel := fs.String("channel", "", "channel name (required)")
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), `Usage:
  aq clear --channel NAME [--addr URL]

Drops every retained token in the channel, including its idempotency keys and
consumer acknowledgement state. The channel and its latest offset are kept, so
the next published token continues from latest_offset + 1.

Flags:
`)
		fs.PrintDefaults()
	}
	if code, ok := parse_flags(fs, args); !ok {
		return code
	}
	if *channel == "" {
		return usage_error(fs, "clear: --channel is required")
	}

	ctx, stop := signal_context()
	defer stop()
	resp, err := new_service_client(*addr).ClearChannel(ctx, &v1.ClearChannelRequest{Channel: *channel})
	if err != nil {
		return fail(stderr, "clear: %v", err)
	}
	fmt.Fprintf(stdout, "cleared: %d\n", resp.GetCleared())
	fmt.Fprintf(stdout, "earliest_offset: %d\n", resp.GetEarliestOffset())
	fmt.Fprintf(stdout, "latest_offset: %d\n", resp.GetLatestOffset())
	return 0
}

// --- reset ----------------------------------------------------------------

func cmd_reset(args []string, rootAddr string, stdout, stderr io.Writer) int {
	fs := new_flag_set("aq reset", stderr)
	addr := fs.String("addr", rootAddr, "queue server base URL")
	channel := fs.String("channel", "", "channel name (required)")
	maxMessages := fs.Uint64("max-messages", 0, "new maximum retained tokens (0 = unlimited); omitted keeps the current policy")
	ttl := fs.Duration("ttl", 0, "new maximum token age, e.g. 30m (0 = no expiry); omitted keeps the current policy")
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), `Usage:
  aq reset --channel NAME [--max-messages N] [--ttl DURATION] [--addr URL]

Resets the channel to a freshly created, empty state: every retained token,
idempotency key and consumer acknowledgement is dropped and offsets restart at
1, so the next published token gets offset 1. The retention policy is kept
unless --max-messages or --ttl is given.

Flags:
`)
		fs.PrintDefaults()
	}
	if code, ok := parse_flags(fs, args); !ok {
		return code
	}
	switch {
	case *channel == "":
		return usage_error(fs, "reset: --channel is required")
	case *ttl < 0:
		return usage_error(fs, "reset: --ttl must not be negative")
	case *ttl > 0 && *ttl < time.Second:
		return usage_error(fs, "reset: --ttl must be at least 1s")
	case *maxMessages > math.MaxUint32:
		return usage_error(fs, "reset: --max-messages is too large")
	}

	configSet := false
	fs.Visit(func(flag *flag.Flag) {
		if flag.Name == "max-messages" || flag.Name == "ttl" {
			configSet = true
		}
	})
	req := &v1.ResetChannelRequest{Channel: *channel}
	if configSet {
		req.Config = &v1.ChannelConfig{
			MaxMessages: uint32(*maxMessages),
			TtlSeconds:  int64(*ttl / time.Second),
		}
	}

	ctx, stop := signal_context()
	defer stop()
	resp, err := new_service_client(*addr).ResetChannel(ctx, req)
	if err != nil {
		return fail(stderr, "reset: %v", err)
	}
	print_channel(stdout, resp.GetChannel())
	return 0
}

// --- ping -----------------------------------------------------------------

// cmd_ping checks the server's /healthz endpoint. It is intentionally simple so
// it can be used as a container health check (the runtime image is distroless
// and has no shell or curl).
func cmd_ping(args []string, rootAddr string, stdout, stderr io.Writer) int {
	fs := new_flag_set("aq ping", stderr)
	addr := fs.String("addr", rootAddr, "queue server base URL")
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), `Usage:
  aq ping [--addr URL]

Checks the queue server's /healthz endpoint. Exits 0 when the server reports
status "ok" and 1 otherwise. It is also used by the image health check.

Flags:
`)
		fs.PrintDefaults()
	}
	if code, ok := parse_flags(fs, args); !ok {
		return code
	}

	ctx, stop := signal_context()
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	baseURL := strings.TrimRight(*addr, "/")
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/healthz", nil)
	if err != nil {
		return fail(stderr, "ping: %v", err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return fail(stderr, "ping: %s is not reachable: %v", baseURL, err)
	}
	defer response.Body.Close()

	var body struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		return fail(stderr, "ping: decode /healthz response: %v", err)
	}
	if response.StatusCode != http.StatusOK || body.Status != "ok" {
		return fail(stderr, "ping: %s reported status %q (HTTP %d)", baseURL, body.Status, response.StatusCode)
	}
	fmt.Fprintf(stdout, "ok: %s\n", baseURL)
	return 0
}

// --- shared output -------------------------------------------------------

func print_channel(w io.Writer, channel *v1.ChannelDescription) {
	cfg := channel.GetConfig()
	fmt.Fprintf(w, "channel: %s\n", channel.GetChannel())
	fmt.Fprintf(w, "earliest_offset: %d\n", channel.GetEarliestOffset())
	fmt.Fprintf(w, "latest_offset: %d\n", channel.GetLatestOffset())
	fmt.Fprintf(w, "count: %d\n", channel.GetCount())
	fmt.Fprintf(w, "created_at: %s\n", format_timestamp(channel.GetCreatedAt()))
	fmt.Fprintf(w, "consumer_count: %d\n", channel.GetConsumerCount())
	fmt.Fprintf(w, "max_messages: %d\n", cfg.GetMaxMessages())
	fmt.Fprintf(w, "ttl: %s\n", format_ttl(cfg.GetTtlSeconds()))
}

func format_timestamp(ts *timestamppb.Timestamp) string {
	if ts == nil {
		return "unknown"
	}
	return ts.AsTime().UTC().Format(time.RFC3339)
}

func format_ttl(seconds int64) string {
	if seconds <= 0 {
		return "none"
	}
	return (time.Duration(seconds) * time.Second).String()
}
