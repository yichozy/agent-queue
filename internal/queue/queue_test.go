package queue_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	v1 "agent-queue/gen/agentqueue/v1"
	"agent-queue/gen/agentqueue/v1/v1connect"
	"agent-queue/internal/queue"
	"agent-queue/internal/store"
)

// testTimeout bounds every RPC and stream in these tests so a regression turns
// into a prompt failure instead of a hung test binary.
const testTimeout = 20 * time.Second

// env is a fully wired end-to-end test environment: the real in-memory store,
// the real queue service, and a Connect client talking to it over HTTP.
type env struct {
	client v1connect.QueueServiceClient
	store  *store.Memory
}

func new_env(t *testing.T, cfg queue.Config) *env {
	t.Helper()
	mem := store.NewMemory(store.MemoryConfig{})
	t.Cleanup(func() { _ = mem.Close() })

	service := queue.New(mem, cfg, nil)
	server := connect.NewServer()
	v1connect.RegisterQueueServiceHandler(server, service)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, server)
	httpServer := httptest.NewServer(mux)
	client := v1connect.NewQueueServiceClient(
		connect.NewClient(connecthttp.NewTransport(httpServer.Client(), httpServer.URL)),
	)
	t.Cleanup(func() {
		httpServer.Client().CloseIdleConnections()
		httpServer.Close()
	})
	return &env{client: client, store: mem}
}

// unary_ctx returns a bounded context for unary calls.
func unary_ctx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

func publish(t *testing.T, client v1connect.QueueServiceClient, channel, payload string) *v1.PublishResponse {
	t.Helper()
	res, err := client.Publish(unary_ctx(t), &v1.PublishRequest{
		Channel: channel,
		Token:   &v1.TokenInput{Payload: []byte(payload)},
	})
	if err != nil {
		t.Fatalf("Publish(%q, %q): %v", channel, payload, err)
	}
	return res
}

func publish_inputs(t *testing.T, client v1connect.QueueServiceClient, channel string, inputs ...*v1.TokenInput) *v1.PublishBatchResponse {
	t.Helper()
	res, err := client.PublishBatch(unary_ctx(t), &v1.PublishBatchRequest{Channel: channel, Tokens: inputs})
	if err != nil {
		t.Fatalf("PublishBatch(%q): %v", channel, err)
	}
	return res
}

func input(payload string) *v1.TokenInput {
	return &v1.TokenInput{Payload: []byte(payload)}
}

func input_with_key(key string) *v1.TokenInput {
	return &v1.TokenInput{IdempotencyKey: key}
}

// require_code asserts that err resolves to the wanted Connect code.
func require_code(t *testing.T, err error, want connect.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with code %v, got nil", want)
	}
	if got := connect.CodeOf(err); got != want {
		t.Fatalf("error code = %v, want %v (err: %v)", got, want, err)
	}
}

// describe fetches a channel description through the API.
func describe(t *testing.T, client v1connect.QueueServiceClient, channel string) *v1.ChannelDescription {
	t.Helper()
	res, err := client.DescribeChannel(unary_ctx(t), &v1.DescribeChannelRequest{Channel: channel})
	if err != nil {
		t.Fatalf("DescribeChannel(%q): %v", channel, err)
	}
	if res.GetChannel() == nil {
		t.Fatalf("DescribeChannel(%q) returned a nil description", channel)
	}
	return res.GetChannel()
}

func u64ptr(value uint64) *uint64 { return &value }

func want_offsets(start uint64, count int) []uint64 {
	offsets := make([]uint64, count)
	for i := range offsets {
		offsets[i] = start + uint64(i)
	}
	return offsets
}

func offsets_of(tokens []*v1.Token) []uint64 {
	offsets := make([]uint64, len(tokens))
	for i, token := range tokens {
		offsets[i] = token.GetOffset()
	}
	return offsets
}

func payloads_of(tokens []*v1.Token) []string {
	payloads := make([]string, len(tokens))
	for i, token := range tokens {
		payloads[i] = string(token.GetPayload())
	}
	return payloads
}

func assert_offsets(t *testing.T, tokens []*v1.Token, want []uint64) {
	t.Helper()
	got := offsets_of(tokens)
	if len(got) != len(want) {
		t.Fatalf("got %d tokens (%v), want %d (%v)", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("token offsets = %v, want %v", got, want)
		}
	}
}

// assert_contiguous asserts that tokens carry consecutive offsets starting at
// first.
func assert_contiguous(t *testing.T, tokens []*v1.Token, first uint64) {
	t.Helper()
	want := want_offsets(first, len(tokens))
	got := offsets_of(tokens)
	if len(got) != len(want) {
		t.Fatalf("got %d tokens, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("token offsets = %v, want contiguous %v", got, want)
		}
	}
}
