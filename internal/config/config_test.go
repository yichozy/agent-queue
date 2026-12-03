package config

import (
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func test_load_with_env(t *testing.T, args []string, env map[string]string) (Config, error) {
	t.Helper()
	return load(args, func(key string) string { return env[key] }, io.Discard)
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := test_load_with_env(t, nil, nil)
	if err != nil {
		t.Fatalf("load defaults: %v", err)
	}
	if cfg.Listen != DefaultListen {
		t.Errorf("Listen = %q, want %q", cfg.Listen, DefaultListen)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel = %v, want info", cfg.LogLevel)
	}
	if cfg.LogFormat != "text" {
		t.Errorf("LogFormat = %q, want text", cfg.LogFormat)
	}
	if cfg.HeartbeatInterval != DefaultHeartbeatInterval {
		t.Errorf("HeartbeatInterval = %s, want %s", cfg.HeartbeatInterval, DefaultHeartbeatInterval)
	}
	if cfg.DefaultMaxMessages != DefaultMaxMessages {
		t.Errorf("DefaultMaxMessages = %d, want %d", cfg.DefaultMaxMessages, DefaultMaxMessages)
	}
	if cfg.DefaultChannelTTL != DefaultChannelTTL {
		t.Errorf("DefaultChannelTTL = %s, want %s", cfg.DefaultChannelTTL, DefaultChannelTTL)
	}
	if cfg.MaxPayloadBytes != DefaultMaxPayloadBytes {
		t.Errorf("MaxPayloadBytes = %d, want %d", cfg.MaxPayloadBytes, DefaultMaxPayloadBytes)
	}
	if cfg.DefaultMaxBatch != DefaultMaxBatch || cfg.MaxBatch != DefaultHardMaxBatch {
		t.Errorf("batches = %d/%d, want %d/%d", cfg.DefaultMaxBatch, cfg.MaxBatch, DefaultMaxBatch, DefaultHardMaxBatch)
	}
	if cfg.MaxBatchTokens != DefaultMaxBatchTokens {
		t.Errorf("MaxBatchTokens = %d, want %d", cfg.MaxBatchTokens, DefaultMaxBatchTokens)
	}
	if len(cfg.CORSOrigins) != 1 || cfg.CORSOrigins[0] != "*" {
		t.Errorf("CORSOrigins = %v, want [*]", cfg.CORSOrigins)
	}
	if cfg.CORSAllowCredentials {
		t.Error("CORSAllowCredentials should default to false")
	}
	if cfg.ShutdownTimeout != DefaultShutdownTimeout || cfg.ReadHeaderTimeout != DefaultReadHeaderTimeout {
		t.Errorf("timeouts = %s/%s", cfg.ShutdownTimeout, cfg.ReadHeaderTimeout)
	}
}

func TestLoadEnvOverrides(t *testing.T) {
	env := map[string]string{
		EnvPrefix + "LISTEN":                 "127.0.0.1:18080",
		EnvPrefix + "LOG_LEVEL":              "debug",
		EnvPrefix + "LOG_FORMAT":             "json",
		EnvPrefix + "HEARTBEAT_INTERVAL":     "2s",
		EnvPrefix + "DEFAULT_MAX_MESSAGES":   "500",
		EnvPrefix + "DEFAULT_TTL":            "30m",
		EnvPrefix + "MAX_PAYLOAD_BYTES":      "2048",
		EnvPrefix + "DEFAULT_MAX_BATCH":      "8",
		EnvPrefix + "MAX_BATCH":              "64",
		EnvPrefix + "MAX_BATCH_TOKENS":       "50",
		EnvPrefix + "CORS_ORIGINS":           "http://localhost:3000, https://app.example.com",
		EnvPrefix + "CORS_ALLOW_CREDENTIALS": "true",
		EnvPrefix + "SHUTDOWN_TIMEOUT":       "3s",
		EnvPrefix + "READ_HEADER_TIMEOUT":    "2s",
	}
	cfg, err := test_load_with_env(t, nil, env)
	if err != nil {
		t.Fatalf("load with env: %v", err)
	}
	if cfg.Listen != "127.0.0.1:18080" {
		t.Errorf("Listen = %q", cfg.Listen)
	}
	if cfg.LogLevel != slog.LevelDebug || cfg.LogFormat != "json" {
		t.Errorf("log = %v/%q", cfg.LogLevel, cfg.LogFormat)
	}
	if cfg.HeartbeatInterval != 2*time.Second {
		t.Errorf("HeartbeatInterval = %s", cfg.HeartbeatInterval)
	}
	if cfg.DefaultMaxMessages != 500 || cfg.DefaultChannelTTL != 30*time.Minute {
		t.Errorf("retention = %d/%s", cfg.DefaultMaxMessages, cfg.DefaultChannelTTL)
	}
	if cfg.MaxPayloadBytes != 2048 || cfg.DefaultMaxBatch != 8 || cfg.MaxBatch != 64 || cfg.MaxBatchTokens != 50 {
		t.Errorf("limits = %d/%d/%d/%d", cfg.MaxPayloadBytes, cfg.DefaultMaxBatch, cfg.MaxBatch, cfg.MaxBatchTokens)
	}
	want := []string{"http://localhost:3000", "https://app.example.com"}
	if len(cfg.CORSOrigins) != len(want) || cfg.CORSOrigins[0] != want[0] || cfg.CORSOrigins[1] != want[1] {
		t.Errorf("CORSOrigins = %v, want %v", cfg.CORSOrigins, want)
	}
	if !cfg.CORSAllowCredentials {
		t.Error("CORSAllowCredentials = false, want true")
	}
	if cfg.ShutdownTimeout != 3*time.Second || cfg.ReadHeaderTimeout != 2*time.Second {
		t.Errorf("timeouts = %s/%s", cfg.ShutdownTimeout, cfg.ReadHeaderTimeout)
	}
}

func TestFlagOverridesEnv(t *testing.T) {
	env := map[string]string{
		EnvPrefix + "LISTEN":             ":1111",
		EnvPrefix + "HEARTBEAT_INTERVAL": "5s",
	}
	args := []string{
		"--listen=:2222",
		"--heartbeat-interval=1s",
		"--log-level=warn",
		"--log-format=json",
		"--default-max-messages=0",
		"--default-ttl=0",
		"--max-payload-bytes=4096",
		"--default-max-batch=4",
		"--max-batch=16",
		"--max-batch-tokens=100",
		"--cors-origins=http://localhost:5173",
		"--shutdown-timeout=4s",
		"--read-header-timeout=3s",
	}
	cfg, err := test_load_with_env(t, args, env)
	if err != nil {
		t.Fatalf("load with flags: %v", err)
	}
	if cfg.Listen != ":2222" {
		t.Errorf("Listen = %q", cfg.Listen)
	}
	if cfg.LogLevel != slog.LevelWarn || cfg.LogFormat != "json" {
		t.Errorf("log = %v/%q", cfg.LogLevel, cfg.LogFormat)
	}
	if cfg.HeartbeatInterval != time.Second {
		t.Errorf("HeartbeatInterval = %s", cfg.HeartbeatInterval)
	}
	if cfg.DefaultMaxMessages != 0 || cfg.DefaultChannelTTL != 0 {
		t.Errorf("retention = %d/%s, want unlimited", cfg.DefaultMaxMessages, cfg.DefaultChannelTTL)
	}
	if cfg.MaxPayloadBytes != 4096 || cfg.DefaultMaxBatch != 4 || cfg.MaxBatch != 16 || cfg.MaxBatchTokens != 100 {
		t.Errorf("limits = %d/%d/%d/%d", cfg.MaxPayloadBytes, cfg.DefaultMaxBatch, cfg.MaxBatch, cfg.MaxBatchTokens)
	}
	if len(cfg.CORSOrigins) != 1 || cfg.CORSOrigins[0] != "http://localhost:5173" {
		t.Errorf("CORSOrigins = %v", cfg.CORSOrigins)
	}
	if cfg.ShutdownTimeout != 4*time.Second || cfg.ReadHeaderTimeout != 3*time.Second {
		t.Errorf("timeouts = %s/%s", cfg.ShutdownTimeout, cfg.ReadHeaderTimeout)
	}
}

func TestCORSDisabledWithEmptyOrigins(t *testing.T) {
	cfg, err := test_load_with_env(t, []string{"--cors-origins="}, nil)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(cfg.CORSOrigins) != 0 {
		t.Errorf("CORSOrigins = %v, want empty", cfg.CORSOrigins)
	}
}

func TestInvalidConfigs(t *testing.T) {
	tests := []struct {
		name string
		args []string
		env  map[string]string
		want string
	}{
		{name: "bad env duration", env: map[string]string{EnvPrefix + "HEARTBEAT_INTERVAL": "soon"}, want: "HEARTBEAT_INTERVAL"},
		{name: "bad env uint", env: map[string]string{EnvPrefix + "MAX_BATCH": "-3"}, want: "MAX_BATCH"},
		{name: "bad env bool", env: map[string]string{EnvPrefix + "CORS_ALLOW_CREDENTIALS": "yes please"}, want: "CORS_ALLOW_CREDENTIALS"},
		{name: "bad flag value", args: []string{"--max-batch=abc"}, want: "max-batch"},
		{name: "positional args", args: []string{"serve"}, want: "unexpected positional"},
		{name: "bad log level", args: []string{"--log-level=loud"}, want: "log level"},
		{name: "bad log format", args: []string{"--log-format=yaml"}, want: "log format"},
		{name: "short heartbeat", args: []string{"--heartbeat-interval=1ms"}, want: "heartbeat"},
		{name: "negative max messages", args: []string{"--default-max-messages=-1"}, want: "default-max-messages"},
		{name: "negative ttl", args: []string{"--default-ttl=-1s"}, want: "default-ttl"},
		{name: "zero payload", args: []string{"--max-payload-bytes=0"}, want: "max-payload-bytes"},
		{name: "zero max batch", args: []string{"--max-batch=0"}, want: "max-batch"},
		{name: "default batch over max", args: []string{"--default-max-batch=100", "--max-batch=10"}, want: "default-max-batch"},
		{name: "credentials with wildcard", args: []string{"--cors-allow-credentials=true"}, want: "wildcard"},
		{name: "empty listen", args: []string{"--listen="}, want: "listen"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := test_load_with_env(t, tt.args, tt.env)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %q does not contain %q", err, tt.want)
			}
		})
	}
}

func TestSplitOrigins(t *testing.T) {
	tests := []struct {
		in   string
		want []string
	}{
		{"", nil},
		{"*", []string{"*"}},
		{" http://a.test , https://b.test ", []string{"http://a.test", "https://b.test"}},
		{"http://a.test,,", []string{"http://a.test"}},
	}
	for _, tt := range tests {
		got := split_origins(tt.in)
		if len(got) != len(tt.want) {
			t.Fatalf("split_origins(%q) = %v, want %v", tt.in, got, tt.want)
		}
		for i := range got {
			if got[i] != tt.want[i] {
				t.Fatalf("split_origins(%q) = %v, want %v", tt.in, got, tt.want)
			}
		}
	}
}

func TestParseLogLevel(t *testing.T) {
	tests := []struct {
		in      string
		want    slog.Level
		wantErr bool
	}{
		{"debug", slog.LevelDebug, false},
		{"INFO", slog.LevelInfo, false},
		{"warn", slog.LevelWarn, false},
		{"error", slog.LevelError, false},
		{"", slog.LevelInfo, false},
		{"verbose", 0, true},
	}
	for _, tt := range tests {
		got, err := parse_log_level(tt.in)
		if tt.wantErr {
			if err == nil {
				t.Fatalf("parse_log_level(%q): expected error", tt.in)
			}
			continue
		}
		if err != nil {
			t.Fatalf("parse_log_level(%q): %v", tt.in, err)
		}
		if got != tt.want {
			t.Fatalf("parse_log_level(%q) = %v, want %v", tt.in, got, tt.want)
		}
	}
}
