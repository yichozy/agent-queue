// Package integration_test exercises the full agent-queue stack over a real
// HTTP connection: transport (CORS, health), ConnectRPC handlers, the in-memory
// store and the generated client stubs.
//
// The central property under test is resumption: a consumer that disconnects
// (network failure, browser refresh, proxy timeout) reconnects and receives
// every token exactly once, from the offset right after the last token it saw.
package integration_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"agent-queue/client"
	v1 "agent-queue/gen/agentqueue/v1"
	v1connect "agent-queue/gen/agentqueue/v1/v1connect"
	"agent-queue/internal/queue"
	"agent-queue/internal/store"
	"agent-queue/internal/transport"
)

type testServer struct {
	t       *testing.T
	store   *store.Memory
	service *queue.Service
	http    *httptest.Server
	client  v1connect.QueueServiceClient
	baseURL string
}

type serverOptions struct {
	storeConfig store.MemoryConfig
	queueConfig queue.Config
	cors        transport.CORSConfig
}

// new_test_server starts the real service on an httptest server. Mutators adjust
// retention, heartbeat and CORS before startup.
func new_test_server(t *testing.T, mutators ...func(*serverOptions)) *testServer {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	opts := serverOptions{
		storeConfig: store.MemoryConfig{
			DefaultChannelConfig: store.ChannelConfig{MaxMessages: 10_000, TTL: time.Hour},
			Logger:               logger,
		},
		queueConfig: queue.Config{
			DefaultChannelConfig: store.ChannelConfig{MaxMessages: 10_000, TTL: time.Hour},
			HeartbeatInterval:    15 * time.Second,
			DefaultMaxBatch:      32,
			MaxBatch:             256,
			MaxPayloadBytes:      1 << 20,
			MaxBatchTokens:       1000,
		},
		cors: transport.CORSConfig{AllowedOrigins: []string{"http://localhost:5173"}},
	}
	for _, mutate := range mutators {
		mutate(&opts)
	}
	st := store.NewMemory(opts.storeConfig)
	svc := queue.New(st, opts.queueConfig, logger)
	handler := transport.NewHandler(transport.Config{
		Logger: logger,
		CORS:   opts.cors,
	}, svc)
	httpSrv := httptest.NewServer(handler)
	t.Cleanup(func() {
		httpSrv.Close()
		_ = st.Close()
	})
	client := v1connect.NewQueueServiceClient(connect.NewClient(connecthttp.NewTransport(httpSrv.Client(), httpSrv.URL)))
	return &testServer{
		t:       t,
		store:   st,
		service: svc,
		http:    httpSrv,
		client:  client,
		baseURL: httpSrv.URL,
	}
}

// publish appends one token and returns its offset.
func (ts *testServer) publish(channel, payload string) uint64 {
	ts.t.Helper()
	resp, err := ts.client.Publish(context.Background(), &v1.PublishRequest{
		Channel: channel,
		Token:   &v1.TokenInput{Payload: []byte(payload)},
	})
	if err != nil {
		ts.t.Fatalf("publish %q: %v", payload, err)
	}
	return resp.Offset
}

// subscribe starts a subscription and returns the stream.
func (ts *testServer) subscribe(req *v1.SubscribeRequest) v1connect.QueueServiceSubscribeClientStream {
	ts.t.Helper()
	stream, err := ts.client.Subscribe(context.Background(), req)
	if err != nil {
		ts.t.Fatalf("subscribe: %v", err)
	}
	// Ensure every stream is closed, even when the test fails early: an open
	// server stream would otherwise block httptest.Server.Close forever.
	ts.t.Cleanup(func() { _ = stream.Close() })
	return stream
}

// next_event receives the next stream event or fails the test. Receive has no
// context parameter, so run it with a deadline to fail fast instead of hanging
// the whole package if the server never sends anything.
func next_event(t *testing.T, stream v1connect.QueueServiceSubscribeClientStream) *v1.SubscribeResponse {
	t.Helper()
	type result struct {
		event *v1.SubscribeResponse
		err   error
	}
	ready := make(chan result, 1)
	go func() {
		event, err := stream.Receive()
		ready <- result{event: event, err: err}
	}()
	select {
	case got := <-ready:
		if got.err != nil {
			t.Fatalf("receive event: %v", got.err)
		}
		return got.event
	case <-time.After(10 * time.Second):
		t.Fatalf("timeout waiting for stream event (server sent nothing for 10s)")
		return nil
	}
}

// expect_opened reads the first event and asserts it is SubscribeOpened.
func expect_opened(t *testing.T, stream v1connect.QueueServiceSubscribeClientStream) *v1.SubscribeOpened {
	t.Helper()
	event := next_event(t, stream)
	opened := event.GetOpened()
	if opened == nil {
		t.Fatalf("first event = %T, want SubscribeOpened", event.GetEvent())
	}
	return opened
}

// collect_payloads reads events until want payloads have been collected,
// ignoring heartbeats. It returns the tokens in stream order.
func collect_payloads(t *testing.T, stream v1connect.QueueServiceSubscribeClientStream, want int) []*v1.Token {
	t.Helper()
	tokens := make([]*v1.Token, 0, want)
	for len(tokens) < want {
		event := next_event(t, stream)
		switch {
		case event.GetHeartbeat() != nil:
			continue
		case event.GetBatch() != nil:
			tokens = append(tokens, event.GetBatch().GetTokens()...)
			if len(tokens) > want {
				// Preserve exactly `want` seen tokens: this simulates losing
				// the tail of a large batch when the connection drops.
				tokens = tokens[:want]
			}
		case event.GetCursorExpired() != nil:
			continue
		case event.GetOpened() != nil:
			t.Fatalf("unexpected second SubscribeOpened")
		default:
			t.Fatalf("unexpected event %T", event.GetEvent())
		}
	}
	return tokens
}

func token_payloads(tokens []*v1.Token) []string {
	out := make([]string, len(tokens))
	for i, token := range tokens {
		out[i] = string(token.GetPayload())
	}
	return out
}

func assert_offsets(t *testing.T, tokens []*v1.Token, first uint64) {
	t.Helper()
	for i, token := range tokens {
		want := first + uint64(i)
		if token.GetOffset() != want {
			t.Fatalf("token[%d] offset = %d, want %d (payloads=%v)", i, token.GetOffset(), want, token_payloads(tokens))
		}
	}
}

func assert_payloads(t *testing.T, tokens []*v1.Token, want []string) {
	t.Helper()
	got := token_payloads(tokens)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("payloads = %v, want %v", got, want)
	}
}

func TestHealthAndCORSOverHTTP(t *testing.T) {
	ts := new_test_server(t)

	resp, err := http.Get(ts.baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200", resp.StatusCode)
	}

	preflight, err := http.NewRequest(http.MethodOptions, ts.baseURL+"/agentqueue.v1.QueueService/Subscribe", nil)
	if err != nil {
		t.Fatalf("build preflight: %v", err)
	}
	preflight.Header.Set("Origin", "http://localhost:5173")
	preflight.Header.Set("Access-Control-Request-Method", "POST")
	preflight.Header.Set("Access-Control-Request-Headers", "content-type, connect-protocol-version")
	preResp, err := http.DefaultClient.Do(preflight)
	if err != nil {
		t.Fatalf("preflight request: %v", err)
	}
	defer preResp.Body.Close()
	if preResp.StatusCode != http.StatusNoContent {
		t.Fatalf("preflight status = %d, want 204", preResp.StatusCode)
	}
	if got := preResp.Header.Get("Access-Control-Allow-Origin"); got != "http://localhost:5173" {
		t.Fatalf("preflight Allow-Origin = %q", got)
	}
}

func TestSubscribeReplaysBacklogFromStart(t *testing.T) {
	ts := new_test_server(t)
	for i := 1; i <= 5; i++ {
		ts.publish("run-1", fmt.Sprintf("t%d", i))
	}

	from := uint64(1)
	stream := ts.subscribe(&v1.SubscribeRequest{Channel: "run-1", FromOffset: &from})
	defer stream.Close()

	opened := expect_opened(t, stream)
	if opened.GetResumeFrom() != 1 || opened.GetEarliestOffset() != 1 || opened.GetLatestOffset() != 5 {
		t.Fatalf("opened = %+v, want resume_from=1 earliest=1 latest=5", opened)
	}
	tokens := collect_payloads(t, stream, 5)
	assert_offsets(t, tokens, 1)
	assert_payloads(t, tokens, []string{"t1", "t2", "t3", "t4", "t5"})
}

func TestResumeAfterDisconnectFromLastReceivedOffset(t *testing.T) {
	ts := new_test_server(t)
	for i := 1; i <= 5; i++ {
		ts.publish("run-2", fmt.Sprintf("t%d", i))
	}

	from := uint64(1)
	stream := ts.subscribe(&v1.SubscribeRequest{Channel: "run-2", FromOffset: &from})
	opened := expect_opened(t, stream)
	if opened.GetResumeFrom() != 1 {
		t.Fatalf("opened.resume_from = %d, want 1", opened.GetResumeFrom())
	}
	first := collect_payloads(t, stream, 3) // pretend 2 more are lost in transit
	assert_payloads(t, first, []string{"t1", "t2", "t3"})
	// Simulate a browser refresh / network drop: the stream dies.
	if err := stream.Close(); err != nil {
		t.Fatalf("close stream: %v", err)
	}
	for i := 6; i <= 8; i++ {
		ts.publish("run-2", fmt.Sprintf("t%d", i))
	}

	// Reconnect after the last handled token: from_offset = last_received + 1.
	lastReceived := first[len(first)-1].GetOffset()
	resume := lastReceived + 1
	reconnected := ts.subscribe(&v1.SubscribeRequest{Channel: "run-2", FromOffset: &resume})
	defer reconnected.Close()
	opened = expect_opened(t, reconnected)
	if opened.GetResumeFrom() != 4 {
		t.Fatalf("resume_from = %d, want 4", opened.GetResumeFrom())
	}
	tokens := collect_payloads(t, reconnected, 5)
	assert_offsets(t, tokens, 4)
	assert_payloads(t, tokens, []string{"t4", "t5", "t6", "t7", "t8"})
}

func TestResumeFromServerSideAckAfterRefresh(t *testing.T) {
	ts := new_test_server(t)
	for i := 1; i <= 4; i++ {
		ts.publish("run-3", fmt.Sprintf("t%d", i))
	}

	from := uint64(1)
	stream := ts.subscribe(&v1.SubscribeRequest{
		Channel:    "run-3",
		FromOffset: &from,
		ConsumerId: "browser-tab-1",
	})
	opened := expect_opened(t, stream)
	if opened.GetConsumerId() != "browser-tab-1" || opened.GetResumeFrom() != 1 {
		t.Fatalf("opened = %+v", opened)
	}
	seen := collect_payloads(t, stream, 4)
	assert_payloads(t, seen, []string{"t1", "t2", "t3", "t4"})

	// The client processes everything, acks, then loses the page. Only the
	// stable consumer id survives (e.g. in localStorage).
	if _, err := ts.client.Ack(context.Background(), &v1.AckRequest{
		Channel:    "run-3",
		ConsumerId: "browser-tab-1",
		Offset:     seen[len(seen)-1].GetOffset(),
	}); err != nil {
		t.Fatalf("ack: %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("close stream: %v", err)
	}
	for i := 5; i <= 7; i++ {
		ts.publish("run-3", fmt.Sprintf("t%d", i))
	}

	// No from_offset: the server uses the consumer's acknowledged offset + 1.
	reconnected := ts.subscribe(&v1.SubscribeRequest{Channel: "run-3", ConsumerId: "browser-tab-1"})
	defer reconnected.Close()
	opened = expect_opened(t, reconnected)
	if opened.GetAckedOffset() != 4 || opened.GetResumeFrom() != 5 {
		t.Fatalf("opened = %+v, want acked=4 resume_from=5", opened)
	}
	tokens := collect_payloads(t, reconnected, 3)
	assert_offsets(t, tokens, 5)
	assert_payloads(t, tokens, []string{"t5", "t6", "t7"})
}

func TestResumeAfterTruncationReportsCursorExpired(t *testing.T) {
	ts := new_test_server(t)
	if _, err := ts.client.CreateChannel(context.Background(), &v1.CreateChannelRequest{
		Channel: "run-4",
		Config:  &v1.ChannelConfig{MaxMessages: 3},
	}); err != nil {
		t.Fatalf("create channel: %v", err)
	}
	for i := 1; i <= 6; i++ {
		ts.publish("run-4", fmt.Sprintf("t%d", i))
	}

	from := uint64(2) // tokens 2..3 are already trimmed away
	stream := ts.subscribe(&v1.SubscribeRequest{Channel: "run-4", FromOffset: &from})
	defer stream.Close()

	opened := expect_opened(t, stream)
	if !opened.GetTruncated() {
		t.Fatalf("opened.truncated = false, want true (opened=%+v)", opened)
	}
	if opened.GetEarliestOffset() != 4 || opened.GetResumeFrom() != 4 || opened.GetLatestOffset() != 6 {
		t.Fatalf("opened = %+v, want earliest=4 resume_from=4 latest=6", opened)
	}
	expired := next_event(t, stream).GetCursorExpired()
	if expired == nil {
		t.Fatalf("expected CursorExpired event after opened")
	}
	if expired.GetRequestedFrom() != 2 || expired.GetEarliestOffset() != 4 || expired.GetSkipped() != 2 {
		t.Fatalf("cursor expired = %+v, want requested=2 earliest=4 skipped=2", expired)
	}
	tokens := collect_payloads(t, stream, 3)
	assert_offsets(t, tokens, 4)
	assert_payloads(t, tokens, []string{"t4", "t5", "t6"})
}

func TestSubscribeBeforePublishThenStreamLive(t *testing.T) {
	ts := new_test_server(t)
	stream := ts.subscribe(&v1.SubscribeRequest{Channel: "run-5"})
	defer stream.Close()

	opened := expect_opened(t, stream)
	if opened.GetResumeFrom() != 1 || opened.GetLatestOffset() != 0 {
		t.Fatalf("opened = %+v, want empty channel starting at 1", opened)
	}
	ts.publish("run-5", "live-1")
	ts.publish("run-5", "live-2")

	tokens := collect_payloads(t, stream, 2)
	assert_offsets(t, tokens, 1)
	assert_payloads(t, tokens, []string{"live-1", "live-2"})
}

func TestIdleHeartbeatIsSent(t *testing.T) {
	ts := new_test_server(t, func(o *serverOptions) {
		o.queueConfig.HeartbeatInterval = 50 * time.Millisecond
	})
	from := uint64(1)
	stream := ts.subscribe(&v1.SubscribeRequest{Channel: "run-6", FromOffset: &from})
	defer stream.Close()
	opened := expect_opened(t, stream)
	if opened.GetHeartbeatIntervalMs() != 50 {
		t.Fatalf("heartbeat_interval_ms = %d, want 50", opened.GetHeartbeatIntervalMs())
	}
	event := next_event(t, stream)
	heartbeat := event.GetHeartbeat()
	if heartbeat == nil {
		t.Fatalf("idle stream event = %T, want Heartbeat", event.GetEvent())
	}
	if heartbeat.GetServerTimeUnixMs() == 0 {
		t.Fatalf("heartbeat server_time_unix_ms = 0")
	}
}

func TestBatchPublishIdempotencyOverTheWire(t *testing.T) {
	ts := new_test_server(t)
	batch := &v1.PublishBatchRequest{
		Channel: "run-7",
		Tokens: []*v1.TokenInput{
			{Payload: []byte("a"), IdempotencyKey: "run-7:1"},
			{Payload: []byte("b"), IdempotencyKey: "run-7:2"},
			{Payload: []byte("a-again"), IdempotencyKey: "run-7:1"},
		},
	}
	resp, err := ts.client.PublishBatch(context.Background(), batch)
	if err != nil {
		t.Fatalf("publish batch: %v", err)
	}
	if len(resp.GetOffsets()) != 3 || resp.GetOffsets()[0] != 1 || resp.GetOffsets()[1] != 2 || resp.GetOffsets()[2] != 1 {
		t.Fatalf("offsets = %v, want [1 2 1]", resp.GetOffsets())
	}
	if resp.GetDuplicateCount() != 1 {
		t.Fatalf("duplicate_count = %d, want 1", resp.GetDuplicateCount())
	}
	// Retrying the whole batch after a network timeout must not duplicate data.
	retry, err := ts.client.PublishBatch(context.Background(), batch)
	if err != nil {
		t.Fatalf("retry batch: %v", err)
	}
	if retry.GetDuplicateCount() != 3 {
		t.Fatalf("retry duplicate_count = %d, want 3", retry.GetDuplicateCount())
	}
	if got := ts.store_info_latest(t, "run-7"); got != 2 {
		t.Fatalf("channel latest offset = %d, want 2", got)
	}
}

// storeInfoLatest reads the latest offset through the public API.
func (ts *testServer) store_info_latest(t *testing.T, channel string) uint64 {
	t.Helper()
	info, err := ts.store.Info(context.Background(), channel)
	if err != nil {
		t.Fatalf("store info: %v", err)
	}
	return info.LatestOffset
}

func TestSubscribeValidationErrors(t *testing.T) {
	ts := new_test_server(t)
	// For server-streaming RPCs, request validation may surface either when the
	// stream is opened or on the first Receive, depending on how quickly the
	// server rejects the call.
	expectInvalidArgument := func(name string, req *v1.SubscribeRequest) {
		t.Helper()
		stream, err := ts.client.Subscribe(context.Background(), req)
		if err == nil {
			_, err = stream.Receive()
			_ = stream.Close()
		}
		if err == nil {
			t.Fatalf("%s: expected invalid argument error", name)
		}
		if code := connect.CodeOf(err); code != connect.CodeInvalidArgument {
			t.Fatalf("%s: error code = %v, want InvalidArgument (err=%v)", name, code, err)
		}
	}
	expectInvalidArgument("bad channel name", &v1.SubscribeRequest{Channel: "bad channel!"})
	zero := uint64(0)
	expectInvalidArgument("from_offset=0", &v1.SubscribeRequest{Channel: "chan", FromOffset: &zero})
}

func TestStreamCancellationEndsSubscription(t *testing.T) {
	ts := new_test_server(t)
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := ts.client.Subscribe(ctx, &v1.SubscribeRequest{Channel: "run-8"})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if opened := expect_opened(t, stream); opened == nil {
		t.Fatal("missing opened event")
	}
	cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if _, err := stream.Receive(); err != nil {
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("subscription did not end after client cancellation")
	}
	if err := stream.Close(); err != nil && !strings.Contains(err.Error(), "closed") {
		t.Fatalf("close stream: %v", err)
	}
}

func TestPublishValidationAndChannelDescription(t *testing.T) {
	ts := new_test_server(t)
	if _, err := ts.client.Publish(context.Background(), &v1.PublishRequest{Channel: "chan"}); err == nil {
		t.Fatal("Publish without token: expected invalid argument")
	} else if code := connect.CodeOf(err); code != connect.CodeInvalidArgument {
		t.Fatalf("nil token error code = %v, want InvalidArgument", code)
	}
	if _, err := ts.client.Publish(context.Background(), &v1.PublishRequest{
		Channel: "chan",
		Token:   &v1.TokenInput{Payload: make([]byte, 2<<20)},
	}); err == nil {
		t.Fatal("Publish oversized payload: expected invalid argument")
	}

	ts.publish("described", "x")
	desc, err := ts.client.DescribeChannel(context.Background(), &v1.DescribeChannelRequest{Channel: "described"})
	if err != nil {
		t.Fatalf("describe channel: %v", err)
	}
	if desc.GetChannel().GetEarliestOffset() != 1 || desc.GetChannel().GetLatestOffset() != 1 || desc.GetChannel().GetCount() != 1 {
		t.Fatalf("description = %+v", desc.GetChannel())
	}

	list, err := ts.client.ListChannels(context.Background(), &v1.ListChannelsRequest{})
	if err != nil {
		t.Fatalf("list channels: %v", err)
	}
	if len(list.GetChannels()) == 0 {
		t.Fatal("ListChannels returned no channels")
	}
}

// TestResumableSubscriberAutoReconnect proves the packaged client library, not
// just raw RPC resumption: it deliberately drops the stream after 4 tokens,
// reconnects on its own, receives every token exactly once and keeps the
// server-side ACK state up to date.
func TestResumableSubscriberAutoReconnect(t *testing.T) {
	ts := new_test_server(t)
	const total = 10
	for i := 1; i <= total; i++ {
		ts.publish("run-9", fmt.Sprintf("t%d", i))
	}

	sub := client.NewSubscriber(client.NewAPI(ts.client), client.Config{
		Channel:             "run-9",
		ConsumerID:          "worker-1",
		FromOffset:          1,
		SimulateDropAfter:   4,
		ReconnectMinBackoff: 10 * time.Millisecond,
		ReconnectMaxBackoff: 50 * time.Millisecond,
		Logger:              slog.New(slog.DiscardHandler),
	})

	var (
		mu       sync.Mutex
		received []*v1.Token
		reached  = make(chan struct{}, 1)
	)
	handler := func(_ context.Context, tokens []*v1.Token) error {
		mu.Lock()
		received = append(received, tokens...)
		count := len(received)
		mu.Unlock()
		if count >= total {
			select {
			case reached <- struct{}{}:
			default:
			}
		}
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- sub.Run(ctx, handler) }()

	select {
	case <-reached:
	case err := <-runErr:
		t.Fatalf("subscriber stopped early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("subscriber did not deliver all tokens within 10s")
	}

	// Wait for the final ACK (sent after the handler returns) to be recorded.
	deadline := time.Now().Add(5 * time.Second)
	for {
		acked, ok, err := ts.store.AckedOffset(context.Background(), "run-9", "worker-1")
		if err != nil {
			t.Fatalf("acked offset: %v", err)
		}
		if ok && acked == total {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("ack state = %d (ok=%v), want %d", acked, ok, total)
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-runErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after cancellation")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != total {
		t.Fatalf("received %d tokens, want %d: %v", len(received), total, token_payloads(received))
	}
	assert_offsets(t, received, 1)
	assert_payloads(t, received, []string{"t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9", "t10"})
}

// TestClearChannelOverTheWire verifies the full-stack ClearChannel semantics:
// retained history and acknowledgement state disappear, while the channel and
// its offset counter survive so the next token continues with latest+1.
func TestClearChannelOverTheWire(t *testing.T) {
	ts := new_test_server(t)
	for i := 1; i <= 4; i++ {
		ts.publish("run-clear", fmt.Sprintf("t%d", i))
	}
	if _, err := ts.client.Ack(context.Background(), &v1.AckRequest{
		Channel:    "run-clear",
		ConsumerId: "consumer-1",
		Offset:     3,
	}); err != nil {
		t.Fatalf("ack: %v", err)
	}

	cleared, err := ts.client.ClearChannel(context.Background(), &v1.ClearChannelRequest{Channel: "run-clear"})
	if err != nil {
		t.Fatalf("clear channel: %v", err)
	}
	if cleared.GetCleared() != 4 || cleared.GetEarliestOffset() != 0 || cleared.GetLatestOffset() != 4 {
		t.Fatalf("clear response = %+v, want cleared 4 earliest 0 latest 4", cleared)
	}

	// A stale from_offset against the emptied channel reports the gap
	// explicitly instead of silently jumping forward.
	oldFrom := uint64(2)
	stale := ts.subscribe(&v1.SubscribeRequest{Channel: "run-clear", FromOffset: &oldFrom})
	defer stale.Close()
	staleOpened := expect_opened(t, stale)
	if !staleOpened.GetTruncated() || staleOpened.GetEarliestOffset() != 0 ||
		staleOpened.GetResumeFrom() != 5 || staleOpened.GetLatestOffset() != 4 {
		t.Fatalf("stale opened = %+v, want truncated resume_from 5 earliest 0 latest 4", staleOpened)
	}
	expired := next_event(t, stale).GetCursorExpired()
	if expired == nil || expired.GetRequestedFrom() != 2 || expired.GetEarliestOffset() != 0 || expired.GetSkipped() != 3 {
		t.Fatalf("cursor expired = %+v, want requested 2 earliest 0 skipped 3", expired)
	}

	// Consumer-based resume state was cleared as well, and new tokens continue
	// from the preserved latest offset.
	resumed := ts.subscribe(&v1.SubscribeRequest{Channel: "run-clear", ConsumerId: "consumer-1"})
	defer resumed.Close()
	opened := expect_opened(t, resumed)
	if opened.GetAckedOffset() != 0 || opened.GetResumeFrom() != 5 {
		t.Fatalf("opened after clear = %+v, want acked 0 resume_from 5", opened)
	}
	ts.publish("run-clear", "t5")
	tokens := collect_payloads(t, resumed, 1)
	assert_offsets(t, tokens, 5)
	assert_payloads(t, tokens, []string{"t5"})

	desc, err := ts.client.DescribeChannel(context.Background(), &v1.DescribeChannelRequest{Channel: "run-clear"})
	if err != nil {
		t.Fatalf("describe: %v", err)
	}
	if desc.GetChannel().GetEarliestOffset() != 5 || desc.GetChannel().GetLatestOffset() != 5 || desc.GetChannel().GetCount() != 1 {
		t.Fatalf("description = %+v, want [5..5] count 1", desc.GetChannel())
	}
}

// TestResetChannelOverTheWire verifies the full reset: history, ACK state and
// the offset counter go back to zero while the channel name survives, and the
// next publish starts at offset 1 again.
func TestResetChannelOverTheWire(t *testing.T) {
	ts := new_test_server(t)
	for i := 1; i <= 3; i++ {
		ts.publish("run-reset", fmt.Sprintf("t%d", i))
	}
	if _, err := ts.client.Ack(context.Background(), &v1.AckRequest{
		Channel:    "run-reset",
		ConsumerId: "consumer-1",
		Offset:     2,
	}); err != nil {
		t.Fatalf("ack: %v", err)
	}

	reset, err := ts.client.ResetChannel(context.Background(), &v1.ResetChannelRequest{Channel: "run-reset"})
	if err != nil {
		t.Fatalf("reset channel: %v", err)
	}
	channel := reset.GetChannel()
	if channel.GetEarliestOffset() != 0 || channel.GetLatestOffset() != 0 ||
		channel.GetCount() != 0 || channel.GetConsumerCount() != 0 {
		t.Fatalf("reset channel = %+v, want empty with latest 0", channel)
	}

	// Offsets restart at 1 for the new lifetime.
	if got := ts.publish("run-reset", "fresh-1"); got != 1 {
		t.Fatalf("publish after reset offset = %d, want 1", got)
	}

	// Consumer ACK state was cleared, so consumer-only resume starts at 1.
	resumed := ts.subscribe(&v1.SubscribeRequest{Channel: "run-reset", ConsumerId: "consumer-1"})
	defer resumed.Close()
	opened := expect_opened(t, resumed)
	if opened.GetAckedOffset() != 0 || opened.GetResumeFrom() != 1 || opened.GetEarliestOffset() != 1 || opened.GetLatestOffset() != 1 {
		t.Fatalf("opened after reset = %+v, want acked 0 resume_from 1 [1..1]", opened)
	}
	tokens := collect_payloads(t, resumed, 1)
	assert_offsets(t, tokens, 1)
	assert_payloads(t, tokens, []string{"fresh-1"})

	desc, err := ts.client.DescribeChannel(context.Background(), &v1.DescribeChannelRequest{Channel: "run-reset"})
	if err != nil {
		t.Fatalf("describe: %v", err)
	}
	if desc.GetChannel().GetLatestOffset() != 1 || desc.GetChannel().GetCount() != 1 {
		t.Fatalf("description = %+v, want latest 1 count 1", desc.GetChannel())
	}
}
