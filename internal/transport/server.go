// Package transport assembles the agent-queue HTTP server: health endpoints,
// ConnectRPC service handlers, CORS for browser clients, request logging and
// panic recovery.
package transport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	v1connect "agent-queue/gen/agentqueue/v1/v1connect"
)

// Config configures the agent-queue HTTP server.
type Config struct {
	// Addr is the TCP address to listen on, for example ":9090".
	Addr string
	// CORS configures browser access. An empty AllowedOrigins disables CORS.
	CORS CORSConfig
	// Logger receives request and lifecycle logs. Nil discards logs.
	Logger *slog.Logger
	// ShutdownTimeout bounds graceful shutdown. Defaults to 10s.
	ShutdownTimeout time.Duration
	// ReadHeaderTimeout bounds request-header parsing. Defaults to 10s.
	ReadHeaderTimeout time.Duration
}

func (c Config) with_defaults() Config {
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = 10 * time.Second
	}
	if c.ReadHeaderTimeout <= 0 {
		c.ReadHeaderTimeout = 10 * time.Second
	}
	return c
}

// NewHandler builds the full HTTP handler tree. It is exposed separately from
// Server so tests (and embedders) can mount the API on their own http.Server.
//
// Routes:
//   - GET /healthz, GET /readyz  liveness/readiness probes
//   - /agentqueue.v1.QueueService/*  ConnectRPC, gRPC and gRPC-Web procedures
func NewHandler(cfg Config, handler v1connect.QueueServiceHandler) http.Handler {
	cfg = cfg.with_defaults()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handle_health)
	mux.HandleFunc("GET /readyz", handle_health)

	server := connect.NewServer()
	v1connect.RegisterQueueServiceHandler(server, handler)
	connecthttp.Mount(mux, server)

	// Outermost first: logging, panic recovery, CORS, routes.
	return with_request_logging(cfg.Logger, with_recovery(cfg.Logger, with_cors(cfg.CORS, mux)))
}

func handle_health(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":  "ok",
		"service": "agent-queue",
		"time":    time.Now().UTC().Format(time.RFC3339Nano),
	})
}

// Server owns the HTTP listener lifecycle for agent-queue.
type Server struct {
	cfg     Config
	handler v1connect.QueueServiceHandler
}

// New returns a Server serving handler at cfg.Addr.
func New(cfg Config, handler v1connect.QueueServiceHandler) *Server {
	return &Server{cfg: cfg.with_defaults(), handler: handler}
}

// Handler returns the HTTP handler tree for this server.
func (s *Server) Handler() http.Handler {
	return NewHandler(s.cfg, s.handler)
}

// Run binds the listener and serves until ctx is canceled (graceful shutdown)
// or the server fails. It returns nil after a clean shutdown.
//
// Long-lived streaming RPCs are canceled when ctx is done, then in-flight
// requests get ShutdownTimeout to finish.
func (s *Server) Run(ctx context.Context) error {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	// gRPC and gRPC-Web clients usually speak HTTP/2; allow it without TLS for
	// local and sidecar deployments.
	protocols.SetUnencryptedHTTP2(true)

	httpServer := &http.Server{
		Addr:              s.cfg.Addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: s.cfg.ReadHeaderTimeout,
		IdleTimeout:       2 * time.Minute,
		Protocols:         protocols,
		// No WriteTimeout: subscriptions are intentionally long-lived.
	}

	// Cancel request contexts when Run's context is done so streaming handlers
	// return promptly before graceful shutdown waits for them.
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	httpServer.BaseContext = func(net.Listener) context.Context { return runCtx }

	listener, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen on %q: %w", s.cfg.Addr, err)
	}
	s.cfg.Logger.Info("agent-queue listening", "addr", listener.Addr().String())

	serveErr := make(chan error, 1)
	go func() { serveErr <- httpServer.Serve(listener) }()

	select {
	case <-ctx.Done():
		cancel() // cancel in-flight streaming subscriptions
		shutdownCtx, done := context.WithTimeout(context.Background(), s.cfg.ShutdownTimeout)
		defer done()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			_ = httpServer.Close()
			return fmt.Errorf("graceful shutdown: %w", err)
		}
		s.cfg.Logger.Info("agent-queue stopped")
		return nil
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve: %w", err)
		}
		return nil
	}
}
