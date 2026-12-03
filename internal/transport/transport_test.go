package transport

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	v1 "agent-queue/gen/agentqueue/v1"
	v1connect "agent-queue/gen/agentqueue/v1/v1connect"
)

func test_logger() *slog.Logger { return slog.New(slog.DiscardHandler) }

func TestHealthEndpoints(t *testing.T) {
	handler := NewHandler(Config{Logger: test_logger()}, v1connect.UnimplementedQueueServiceHandler{})
	srv := httptest.NewServer(handler)
	defer srv.Close()

	for _, path := range []string{"/healthz", "/readyz"} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		var body map[string]any
		decodeErr := json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", path, resp.StatusCode)
		}
		if decodeErr != nil {
			t.Fatalf("decode %s body: %v", path, decodeErr)
		}
		if body["status"] != "ok" {
			t.Fatalf("GET %s status field = %v, want ok", path, body["status"])
		}
		if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
			t.Fatalf("GET %s content-type = %q", path, ct)
		}
	}
}

func TestQueueServiceIsMounted(t *testing.T) {
	handler := NewHandler(Config{Logger: test_logger()}, v1connect.UnimplementedQueueServiceHandler{})
	srv := httptest.NewServer(handler)
	defer srv.Close()

	client := v1connect.NewQueueServiceClient(connect.NewClient(connecthttp.NewTransport(http.DefaultClient, srv.URL)))
	_, err := client.Publish(context.Background(), &v1.PublishRequest{Channel: "test"})
	if err == nil {
		t.Fatal("Publish: expected error from unimplemented handler")
	}
	if code := connect.CodeOf(err); code != connect.CodeUnimplemented {
		t.Fatalf("Publish error code = %v, want %v (err=%v)", code, connect.CodeUnimplemented, err)
	}
}

func TestCORSPreflightAllowed(t *testing.T) {
	handler := NewHandler(Config{
		Logger: test_logger(),
		CORS: CORSConfig{
			AllowedOrigins: []string{"http://localhost:3000"},
			MaxAge:         time.Minute,
		},
	}, v1connect.UnimplementedQueueServiceHandler{})

	req := httptest.NewRequest(http.MethodOptions, "/agentqueue.v1.QueueService/Publish", nil)
	req.Header.Set("Origin", "http://localhost:3000")
	req.Header.Set("Access-Control-Request-Method", "POST")
	req.Header.Set("Access-Control-Request-Headers", "content-type, connect-protocol-version")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("preflight status = %d, want 204", rec.Code)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:3000" {
		t.Fatalf("Allow-Origin = %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Methods"); !strings.Contains(got, "POST") {
		t.Fatalf("Allow-Methods = %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Headers"); !strings.Contains(strings.ToLower(got), "connect-protocol-version") {
		t.Fatalf("Allow-Headers = %q", got)
	}
	if got := rec.Header().Get("Access-Control-Max-Age"); got != "60" {
		t.Fatalf("Max-Age = %q, want 60", got)
	}
	if got := strings.Join(rec.Header().Values("Vary"), ","); !strings.Contains(got, "Origin") {
		t.Fatalf("Vary = %q, want Origin", got)
	}
}

func TestCORSPreflightDisallowedOrigin(t *testing.T) {
	handler := NewHandler(Config{
		Logger: test_logger(),
		CORS:   CORSConfig{AllowedOrigins: []string{"http://localhost:3000"}},
	}, v1connect.UnimplementedQueueServiceHandler{})

	req := httptest.NewRequest(http.MethodOptions, "/agentqueue.v1.QueueService/Publish", nil)
	req.Header.Set("Origin", "https://evil.example.com")
	req.Header.Set("Access-Control-Request-Method", "POST")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("preflight status = %d, want 403", rec.Code)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("Allow-Origin = %q, want empty", got)
	}
}

func TestCORSActualRequestHeaders(t *testing.T) {
	handler := NewHandler(Config{
		Logger: test_logger(),
		CORS:   CORSConfig{AllowedOrigins: []string{"http://localhost:3000/"}},
	}, v1connect.UnimplementedQueueServiceHandler{})

	req := httptest.NewRequest(http.MethodPost, "/agentqueue.v1.QueueService/Publish", strings.NewReader(`{"channel":"x"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "http://localhost:3000")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req) // unimplemented handler still proves middleware ran

	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:3000" {
		t.Fatalf("Allow-Origin = %q", got)
	}
	if got := rec.Header().Get("Access-Control-Expose-Headers"); !strings.Contains(got, "Grpc-Status") {
		t.Fatalf("Expose-Headers = %q", got)
	}
}

func TestCORSWildcard(t *testing.T) {
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	handler := with_cors(CORSConfig{AllowedOrigins: []string{"*"}}, next)

	req := httptest.NewRequest(http.MethodPost, "/rpc", strings.NewReader("{}"))
	req.Header.Set("Origin", "https://any.example.com")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("Allow-Origin = %q, want *", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "" {
		t.Fatalf("Allow-Credentials = %q, want empty without credentials", got)
	}
}

func TestCORSCredentialsEchoesOrigin(t *testing.T) {
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	handler := with_cors(CORSConfig{AllowedOrigins: []string{"*"}, AllowCredentials: true}, next)

	req := httptest.NewRequest(http.MethodPost, "/rpc", strings.NewReader("{}"))
	req.Header.Set("Origin", "https://app.example.com")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://app.example.com" {
		t.Fatalf("Allow-Origin = %q, want echoed origin", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "true" {
		t.Fatalf("Allow-Credentials = %q, want true", got)
	}
}

func TestCORSDisabled(t *testing.T) {
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	handler := with_cors(CORSConfig{}, next)

	req := httptest.NewRequest(http.MethodPost, "/rpc", strings.NewReader("{}"))
	req.Header.Set("Origin", "https://app.example.com")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("Allow-Origin = %q, want empty when CORS is disabled", got)
	}
}

func TestRecoveryWritesInternalServerError(t *testing.T) {
	handler := with_recovery(test_logger(), http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	}))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/panics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
}

func TestRecoveryAbortsAfterHeaders(t *testing.T) {
	rec := httptest.NewRecorder()
	recorder := &statusRecorder{ResponseWriter: rec, status: http.StatusOK}
	recorder.WriteHeader(http.StatusOK)

	handler := with_recovery(test_logger(), http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom after headers")
	}))

	aborted := false
	func() {
		defer func() {
			recovered := recover()
			if recovered == nil {
				return
			}
			if recovered != http.ErrAbortHandler {
				t.Fatalf("recovered %v, want http.ErrAbortHandler", recovered)
			}
			aborted = true
		}()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/panics", nil))
	}()
	if !aborted {
		t.Fatal("expected the recovery middleware to abort the connection")
	}
}

func TestServerRunGracefulShutdown(t *testing.T) {
	srv := New(Config{
		Addr:            "127.0.0.1:0",
		Logger:          test_logger(),
		ShutdownTimeout: 2 * time.Second,
	}, v1connect.UnimplementedQueueServiceHandler{})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()

	// Give the listener time to come up, then trigger shutdown.
	time.Sleep(150 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after context cancellation")
	}
}

func TestServerRunListenError(t *testing.T) {
	srv := New(Config{Addr: "256.256.256.256:99999", Logger: test_logger()}, v1connect.UnimplementedQueueServiceHandler{})
	err := srv.Run(context.Background())
	if err == nil {
		t.Fatal("Run: expected listen error")
	}
	if !strings.Contains(err.Error(), "listen") {
		t.Fatalf("Run error = %v, want listen error", err)
	}
}
