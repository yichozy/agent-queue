// Package config loads the agent-queue server configuration from environment
// variables and command-line flags.
//
// Precedence is: built-in defaults < environment variables < flags. Every flag
// has an AGENT_QUEUE_-prefixed environment variable counterpart.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// EnvPrefix is the prefix of every environment variable understood by Load.
const EnvPrefix = "AGENT_QUEUE_"

// Built-in defaults.
const (
	DefaultListen             = ":9090"
	DefaultLogLevel           = "info"
	DefaultLogFormat          = "text"
	DefaultHeartbeatInterval  = 15 * time.Second
	DefaultMaxMessages        = 10000
	DefaultChannelTTL         = time.Hour
	DefaultMaxPayloadBytes    = 64 << 10 // 64 KiB
	DefaultMaxBatch           = 32
	DefaultHardMaxBatch       = 256
	DefaultMaxBatchTokens     = 1000
	DefaultCORSOrigins        = "*"
	DefaultShutdownTimeout    = 10 * time.Second
	DefaultReadHeaderTimeout  = 10 * time.Second
	minHeartbeatInterval      = 100 * time.Millisecond
	maxHardMaxBatch           = 1024
	maxMaxPayloadBytes        = 16 << 20 // 16 MiB
	maxMaxBatchTokens         = 100_000
	maxDefaultMaxMessages     = 10_000_000
	maxChannelTTL             = 7 * 24 * time.Hour
	defaultMaxShutdownTimeout = 5 * time.Minute
	maxReadHeaderTimeout      = time.Minute
)

// Config is the fully validated server configuration.
type Config struct {
	// Listen is the TCP address the HTTP server binds to.
	Listen string
	// LogLevel and LogFormat configure the structured logger.
	LogLevel  slog.Level
	LogFormat string // "text" or "json"

	// HeartbeatInterval is how long a subscription may be idle before the
	// server sends a Heartbeat event.
	HeartbeatInterval time.Duration

	// DefaultMaxMessages and DefaultChannelTTL are the retention policy applied
	// to channels created implicitly (by Publish or Subscribe).
	DefaultMaxMessages int
	DefaultChannelTTL  time.Duration

	// MaxPayloadBytes is the largest accepted token payload.
	MaxPayloadBytes int
	// DefaultMaxBatch is the default tokens-per-frame for subscriptions.
	DefaultMaxBatch uint32
	// MaxBatch is the hard upper bound on tokens-per-frame.
	MaxBatch uint32
	// MaxBatchTokens is the hard upper bound on PublishBatch inputs.
	MaxBatchTokens int

	// CORSOrigins is the list of allowed browser origins. "*" allows any
	// origin. An empty list disables CORS headers entirely.
	CORSOrigins []string
	// CORSAllowCredentials enables Access-Control-Allow-Credentials. It cannot
	// be combined with a wildcard origin.
	CORSAllowCredentials bool

	// ShutdownTimeout bounds graceful shutdown of in-flight RPCs.
	ShutdownTimeout time.Duration
	// ReadHeaderTimeout bounds request header parsing.
	ReadHeaderTimeout time.Duration
}

// Load parses args (without the program name) on top of environment defaults.
func Load(args []string) (Config, error) {
	return load(args, os.Getenv, os.Stderr)
}

// load is the testable form of Load.
func load(args []string, getenv func(string) string, output io.Writer) (Config, error) {
	env := &envSource{getenv: getenv}

	listen := env.str("LISTEN", DefaultListen)
	logLevel := env.str("LOG_LEVEL", DefaultLogLevel)
	logFormat := env.str("LOG_FORMAT", DefaultLogFormat)
	heartbeat := env.duration("HEARTBEAT_INTERVAL", DefaultHeartbeatInterval)
	defaultMaxMessages := env.int("DEFAULT_MAX_MESSAGES", DefaultMaxMessages)
	defaultTTL := env.duration("DEFAULT_TTL", DefaultChannelTTL)
	maxPayloadBytes := env.int("MAX_PAYLOAD_BYTES", DefaultMaxPayloadBytes)
	defaultMaxBatch := env.uint("DEFAULT_MAX_BATCH", DefaultMaxBatch)
	hardMaxBatch := env.uint("MAX_BATCH", DefaultHardMaxBatch)
	maxBatchTokens := env.int("MAX_BATCH_TOKENS", DefaultMaxBatchTokens)
	corsOrigins := env.str("CORS_ORIGINS", DefaultCORSOrigins)
	corsCredentials := env.bool("CORS_ALLOW_CREDENTIALS", false)
	shutdownTimeout := env.duration("SHUTDOWN_TIMEOUT", DefaultShutdownTimeout)
	readHeaderTimeout := env.duration("READ_HEADER_TIMEOUT", DefaultReadHeaderTimeout)
	if err := errors.Join(env.errs...); err != nil {
		return Config{}, fmt.Errorf("invalid environment configuration: %w", err)
	}

	fs := flag.NewFlagSet("agent-queue", flag.ContinueOnError)
	fs.SetOutput(output)
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "agent-queue - resumable token queue (ConnectRPC)\n\n")
		fmt.Fprintf(fs.Output(), "Usage: agent-queue [flags]\n\nFlags:\n")
		fs.PrintDefaults()
		fmt.Fprintf(fs.Output(), "\nEnvironment variables use the %s prefix, e.g. %sLISTEN.\n", EnvPrefix, EnvPrefix)
	}

	fs.String("listen", listen, "TCP address to listen on")
	fs.String("log-level", logLevel, "log level: debug, info, warn or error")
	fs.String("log-format", logFormat, "log format: text or json")
	fs.Duration("heartbeat-interval", heartbeat, "idle heartbeat interval for subscriptions")
	fs.Int("default-max-messages", defaultMaxMessages, "retention: max tokens per implicitly created channel (0 = unlimited)")
	fs.Duration("default-ttl", defaultTTL, "retention: token TTL for implicitly created channels (0 = no expiry)")
	fs.Int("max-payload-bytes", maxPayloadBytes, "maximum accepted token payload size")
	fs.Uint("default-max-batch", uint(defaultMaxBatch), "default tokens per subscription frame")
	fs.Uint("max-batch", uint(hardMaxBatch), "hard maximum tokens per subscription frame")
	fs.Int("max-batch-tokens", maxBatchTokens, "maximum tokens per PublishBatch call")
	fs.String("cors-origins", corsOrigins, "comma-separated allowed browser origins; * allows all; empty disables CORS")
	fs.Bool("cors-allow-credentials", corsCredentials, "allow browser credentials (requires explicit origins)")
	fs.Duration("shutdown-timeout", shutdownTimeout, "graceful shutdown timeout")
	fs.Duration("read-header-timeout", readHeaderTimeout, "HTTP read header timeout")
	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(fs.Args(), " "))
	}

	cfg := Config{
		Listen:               strings.TrimSpace(fs.Lookup("listen").Value.String()),
		LogFormat:            strings.ToLower(strings.TrimSpace(fs.Lookup("log-format").Value.String())),
		HeartbeatInterval:    duration_flag(fs, "heartbeat-interval"),
		DefaultMaxMessages:   int_flag(fs, "default-max-messages"),
		DefaultChannelTTL:    duration_flag(fs, "default-ttl"),
		MaxPayloadBytes:      int_flag(fs, "max-payload-bytes"),
		MaxBatchTokens:       int_flag(fs, "max-batch-tokens"),
		CORSAllowCredentials: bool_flag(fs, "cors-allow-credentials"),
		ShutdownTimeout:      duration_flag(fs, "shutdown-timeout"),
		ReadHeaderTimeout:    duration_flag(fs, "read-header-timeout"),
	}
	var err error
	logLevelText := strings.TrimSpace(fs.Lookup("log-level").Value.String())
	if cfg.LogLevel, err = parse_log_level(logLevelText); err != nil {
		return Config{}, err
	}
	cfg.DefaultMaxBatch, err = uint32_flag(fs, "default-max-batch")
	if err != nil {
		return Config{}, err
	}
	cfg.MaxBatch, err = uint32_flag(fs, "max-batch")
	if err != nil {
		return Config{}, err
	}
	cfg.CORSOrigins = split_origins(fs.Lookup("cors-origins").Value.String())
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) validate() error {
	switch {
	case c.Listen == "":
		return errors.New("listen address must not be empty")
	case c.LogFormat != "text" && c.LogFormat != "json":
		return fmt.Errorf("log format must be text or json, got %q", c.LogFormat)
	case c.HeartbeatInterval < minHeartbeatInterval:
		return fmt.Errorf("heartbeat interval must be at least %s, got %s", minHeartbeatInterval, c.HeartbeatInterval)
	case c.DefaultMaxMessages < 0 || c.DefaultMaxMessages > maxDefaultMaxMessages:
		return fmt.Errorf("default-max-messages must be between 0 and %d, got %d", maxDefaultMaxMessages, c.DefaultMaxMessages)
	case c.DefaultChannelTTL < 0 || c.DefaultChannelTTL > maxChannelTTL:
		return fmt.Errorf("default-ttl must be between 0 and %s, got %s", maxChannelTTL, c.DefaultChannelTTL)
	case c.MaxPayloadBytes <= 0 || c.MaxPayloadBytes > maxMaxPayloadBytes:
		return fmt.Errorf("max-payload-bytes must be between 1 and %d, got %d", maxMaxPayloadBytes, c.MaxPayloadBytes)
	case c.MaxBatch == 0 || c.MaxBatch > maxHardMaxBatch:
		return fmt.Errorf("max-batch must be between 1 and %d, got %d", maxHardMaxBatch, c.MaxBatch)
	case c.DefaultMaxBatch == 0 || c.DefaultMaxBatch > c.MaxBatch:
		return fmt.Errorf("default-max-batch must be between 1 and max-batch (%d), got %d", c.MaxBatch, c.DefaultMaxBatch)
	case c.MaxBatchTokens <= 0 || c.MaxBatchTokens > maxMaxBatchTokens:
		return fmt.Errorf("max-batch-tokens must be between 1 and %d, got %d", maxMaxBatchTokens, c.MaxBatchTokens)
	case c.ShutdownTimeout <= 0 || c.ShutdownTimeout > defaultMaxShutdownTimeout:
		return fmt.Errorf("shutdown-timeout must be between 0 and %s, got %s", defaultMaxShutdownTimeout, c.ShutdownTimeout)
	case c.ReadHeaderTimeout <= 0 || c.ReadHeaderTimeout > maxReadHeaderTimeout:
		return fmt.Errorf("read-header-timeout must be between 0 and %s, got %s", maxReadHeaderTimeout, c.ReadHeaderTimeout)
	}
	if c.CORSAllowCredentials && contains_string(c.CORSOrigins, "*") {
		return errors.New("cors-allow-credentials cannot be combined with the wildcard origin \"*\"")
	}
	return nil
}

func contains_string(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}

func split_origins(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	origins := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			origins = append(origins, p)
		}
	}
	return origins
}

func parse_log_level(raw string) (slog.Level, error) {
	if raw == "" {
		return slog.LevelInfo, nil
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(strings.ToLower(raw))); err != nil {
		return 0, fmt.Errorf("invalid log level %q (want debug, info, warn or error)", raw)
	}
	return level, nil
}

// Flag value helpers: flag.FlagSet does not expose typed values, so read them
// back from the registered flags after Parse.
func duration_flag(fs *flag.FlagSet, name string) time.Duration {
	v, _ := time.ParseDuration(fs.Lookup(name).Value.String())
	return v
}

func int_flag(fs *flag.FlagSet, name string) int {
	v, _ := strconv.Atoi(fs.Lookup(name).Value.String())
	return v
}

func bool_flag(fs *flag.FlagSet, name string) bool {
	v, _ := strconv.ParseBool(fs.Lookup(name).Value.String())
	return v
}

func uint32_flag(fs *flag.FlagSet, name string) (uint32, error) {
	raw := fs.Lookup(name).Value.String()
	v, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid value for --%s: %q", name, raw)
	}
	return uint32(v), nil
}

// envSource reads and parses environment variables, collecting parse errors.
type envSource struct {
	getenv func(string) string
	errs   []error
}

func (e *envSource) raw(name string) string {
	return strings.TrimSpace(e.getenv(EnvPrefix + name))
}

func (e *envSource) str(name, def string) string {
	if v := e.raw(name); v != "" {
		return v
	}
	return def
}

func (e *envSource) duration(name string, def time.Duration) time.Duration {
	raw := e.raw(name)
	if raw == "" {
		return def
	}
	v, err := time.ParseDuration(raw)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("%s%s=%q: %w", EnvPrefix, name, raw, err))
		return def
	}
	return v
}

func (e *envSource) int(name string, def int) int {
	raw := e.raw(name)
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("%s%s=%q: %w", EnvPrefix, name, raw, err))
		return def
	}
	return v
}

func (e *envSource) uint(name string, def uint32) uint32 {
	raw := e.raw(name)
	if raw == "" {
		return def
	}
	v, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("%s%s=%q: %w", EnvPrefix, name, raw, err))
		return def
	}
	return uint32(v)
}

func (e *envSource) bool(name string, def bool) bool {
	raw := e.raw(name)
	if raw == "" {
		return def
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("%s%s=%q: %w", EnvPrefix, name, raw, err))
		return def
	}
	return v
}
