// Command agent-queue runs the resumable token queue server.
//
// The server exposes ConnectRPC (and therefore gRPC / gRPC-Web) procedures for
// publishing tokens into named channels and subscribing to them with resumable
// server-streaming, plus JSON health probes at /healthz and /readyz.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"agent-queue/internal/config"
	"agent-queue/internal/queue"
	"agent-queue/internal/store"
	"agent-queue/internal/transport"
)

// version is overridden at build time via -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if len(os.Args) == 2 && (os.Args[1] == "--version" || os.Args[1] == "-version") {
		fmt.Printf("agent-queue %s\n", version)
		return
	}
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintf(os.Stderr, "agent-queue: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cfg, err := config.Load(args)
	if err != nil {
		return err
	}
	logger := new_logger(cfg)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	retention := store.ChannelConfig{
		MaxMessages: cfg.DefaultMaxMessages,
		TTL:         cfg.DefaultChannelTTL,
	}
	st := store.NewMemory(store.MemoryConfig{
		DefaultChannelConfig: retention,
		Logger:               logger,
	})
	defer func() {
		if err := st.Close(); err != nil {
			logger.Warn("closing store", "error", err)
		}
	}()

	svc := queue.New(st, queue.Config{
		DefaultChannelConfig: retention,
		HeartbeatInterval:    cfg.HeartbeatInterval,
		DefaultMaxBatch:      cfg.DefaultMaxBatch,
		MaxBatch:             cfg.MaxBatch,
		MaxPayloadBytes:      cfg.MaxPayloadBytes,
		MaxBatchTokens:       cfg.MaxBatchTokens,
	}, logger)

	srv := transport.New(transport.Config{
		Addr: cfg.Listen,
		CORS: transport.CORSConfig{
			AllowedOrigins:   cfg.CORSOrigins,
			AllowCredentials: cfg.CORSAllowCredentials,
			MaxAge:           10 * time.Minute,
		},
		Logger:            logger,
		ShutdownTimeout:   cfg.ShutdownTimeout,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
	}, svc)

	logger.Info("agent-queue starting",
		"version", version,
		"listen", cfg.Listen,
		"heartbeat_interval", cfg.HeartbeatInterval,
		"default_max_messages", cfg.DefaultMaxMessages,
		"default_ttl", cfg.DefaultChannelTTL,
		"cors_origins", cfg.CORSOrigins,
	)
	return srv.Run(ctx)
}

// new_logger builds the process logger from configuration.
func new_logger(cfg config.Config) *slog.Logger {
	opts := &slog.HandlerOptions{Level: cfg.LogLevel}
	var handler slog.Handler
	if cfg.LogFormat == "json" {
		handler = slog.NewJSONHandler(os.Stderr, opts)
	} else {
		handler = slog.NewTextHandler(os.Stderr, opts)
	}
	return slog.New(handler)
}
