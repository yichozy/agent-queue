package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"

	v1 "agent-queue/gen/agentqueue/v1"
)

const testTimeout = 5 * time.Second

// --- fakes ---------------------------------------------------------------

// scriptedStream is a Stream driven by a fixed list of events. When block is
// true and the scripted events are exhausted, Receive blocks until the context
// is canceled or the stream is closed, which simulates a healthy but quiet
// subscription.
type scriptedStream struct {
	ctx     context.Context
	events  []*v1.SubscribeResponse
	termErr error
	block   bool

	closed    chan struct{}
	closeOnce sync.Once
	closes    atomic.Int32
}

func new_test_stream(ctx context.Context, block bool, termErr error, events ...*v1.SubscribeResponse) *scriptedStream {
	return &scriptedStream{
		ctx:     ctx,
		events:  events,
		termErr: termErr,
		block:   block,
		closed:  make(chan struct{}),
	}
}

func (s *scriptedStream) Receive() (*v1.SubscribeResponse, error) {
	if len(s.events) > 0 {
		ev := s.events[0]
		s.events = s.events[1:]
		return ev, nil
	}
	if s.block {
		select {
		case <-s.ctx.Done():
			return nil, s.ctx.Err()
		case <-s.closed:
			return nil, io.EOF
		}
	}
	if s.termErr != nil {
		return nil, s.termErr
	}
	return nil, io.EOF
}

func (s *scriptedStream) Close() error {
	s.closeOnce.Do(func() {
		s.closes.Add(1)
		close(s.closed)
	})
	return nil
}

type subscribeHandler func(ctx context.Context, call int, req *v1.SubscribeRequest) (Stream, error)
type ackHandler func(ctx context.Context, req *v1.AckRequest) (*v1.AckResponse, error)

// fakeAPI is an in-memory API whose Subscribe calls are scripted per call
// number and whose Ack calls are recorded.
type fakeAPI struct {
	mu        sync.Mutex
	callCount int
	reqs      []*v1.SubscribeRequest
	acks      []*v1.AckRequest
	handle    subscribeHandler
	ackFn     ackHandler
}

var _ API = (*fakeAPI)(nil)

func (f *fakeAPI) Subscribe(ctx context.Context, req *v1.SubscribeRequest) (Stream, error) {
	f.mu.Lock()
	f.callCount++
	call := f.callCount
	f.reqs = append(f.reqs, req)
	handle := f.handle
	f.mu.Unlock()
	if handle == nil {
		return nil, errors.New("fakeAPI: no Subscribe handler configured")
	}
	return handle(ctx, call, req)
}

func (f *fakeAPI) Ack(ctx context.Context, req *v1.AckRequest) (*v1.AckResponse, error) {
	f.mu.Lock()
	f.acks = append(f.acks, req)
	ackFn := f.ackFn
	f.mu.Unlock()
	if ackFn != nil {
		return ackFn(ctx, req)
	}
	return &v1.AckResponse{AckedOffset: req.GetOffset()}, nil
}

func (f *fakeAPI) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.callCount
}

func (f *fakeAPI) requests() []*v1.SubscribeRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.reqs)
}

func (f *fakeAPI) ack_requests() []*v1.AckRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.acks)
}

// --- event builders ------------------------------------------------------

func opened_event(resumeFrom uint64) *v1.SubscribeResponse {
	return &v1.SubscribeResponse{
		Event: &v1.SubscribeResponse_Opened{
			Opened: &v1.SubscribeOpened{
				Channel:    "test",
				ResumeFrom: resumeFrom,
			},
		},
	}
}

func batch_event(offsets ...uint64) *v1.SubscribeResponse {
	tokens := make([]*v1.Token, len(offsets))
	for i, offset := range offsets {
		tokens[i] = &v1.Token{
			Offset:  offset,
			Payload: []byte(fmt.Sprintf("tok-%d", offset)),
		}
	}
	return &v1.SubscribeResponse{
		Event: &v1.SubscribeResponse_Batch{Batch: &v1.TokenBatch{Tokens: tokens}},
	}
}

func cursor_expired_event(requestedFrom, earliestOffset, skipped uint64) *v1.SubscribeResponse {
	return &v1.SubscribeResponse{
		Event: &v1.SubscribeResponse_CursorExpired{
			CursorExpired: &v1.CursorExpired{
				RequestedFrom:  requestedFrom,
				EarliestOffset: earliestOffset,
				Skipped:        skipped,
			},
		},
	}
}

func heartbeat_event(latestOffset uint64) *v1.SubscribeResponse {
	return &v1.SubscribeResponse{
		Event: &v1.SubscribeResponse_Heartbeat{
			Heartbeat: &v1.Heartbeat{LatestOffset: latestOffset},
		},
	}
}

// --- helpers -------------------------------------------------------------

func test_config(channel string) Config {
	return Config{
		Channel:             channel,
		ReconnectMinBackoff: 500 * time.Microsecond,
		ReconnectMaxBackoff: 2 * time.Millisecond,
	}
}

func noop_handler(context.Context, []*v1.Token) error { return nil }

func collecting_handler(ch chan<- uint64) Handler {
	return func(_ context.Context, tokens []*v1.Token) error {
		for _, tok := range tokens {
			ch <- tok.GetOffset()
		}
		return nil
	}
}

func run_subscriber(t *testing.T, ctx context.Context, sub *Subscriber, handler Handler) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- sub.Run(ctx, handler)
	}()
	return done
}

func wait_result(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(testTimeout):
		t.Fatal("Run did not return within timeout")
		return nil
	}
}

func wait_for_value[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(testTimeout):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

func wait_offsets(t *testing.T, ch <-chan uint64, n int) []uint64 {
	t.Helper()
	offsets := make([]uint64, 0, n)
	for len(offsets) < n {
		offsets = append(offsets, wait_for_value(t, ch, fmt.Sprintf("offset %d of %d", len(offsets)+1, n)))
	}
	return offsets
}

func drain_offsets(ch <-chan uint64) []uint64 {
	var offsets []uint64
	for {
		select {
		case offset := <-ch:
			offsets = append(offsets, offset)
		default:
			return offsets
		}
	}
}

// --- tests ---------------------------------------------------------------

// A clean EOF must reconnect with from_offset = last delivered + 1 and deliver
// the stream exactly once, in order, with no gaps or duplicates.
func TestReconnectResumesWithoutGapsOrDuplicates(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu      sync.Mutex
		streams []*scriptedStream
	)
	record := func(st *scriptedStream) {
		mu.Lock()
		streams = append(streams, st)
		mu.Unlock()
	}

	secondFrom := make(chan uint64, 1)
	reconnects := make(chan uint64, 4)
	api := &fakeAPI{handle: func(sctx context.Context, call int, req *v1.SubscribeRequest) (Stream, error) {
		switch call {
		case 1:
			if req.FromOffset != nil {
				t.Errorf("first Subscribe: FromOffset = %d, want unset", req.GetFromOffset())
			}
			if id := req.GetConsumerId(); id != "" {
				t.Errorf("first Subscribe: ConsumerId = %q, want empty", id)
			}
			st := new_test_stream(sctx, false, io.EOF, opened_event(1), batch_event(1, 2))
			record(st)
			return st, nil
		case 2:
			secondFrom <- req.GetFromOffset()
			st := new_test_stream(sctx, true, nil, opened_event(3), batch_event(3, 4))
			record(st)
			return st, nil
		default:
			return nil, fmt.Errorf("unexpected Subscribe call %d", call)
		}
	}}

	cfg := test_config("resume")
	cfg.OnReconnect = func(attempt int, err error, nextOffset uint64) {
		if attempt == 1 && err != nil {
			reconnects <- nextOffset
		}
	}

	got := make(chan uint64, 64)
	sub := NewSubscriber(api, cfg)
	done := run_subscriber(t, ctx, sub, collecting_handler(got))

	offsets := wait_offsets(t, got, 4)
	if !slices.Equal(offsets, []uint64{1, 2, 3, 4}) {
		t.Fatalf("handler offsets = %v, want [1 2 3 4]", offsets)
	}
	if from := wait_for_value(t, secondFrom, "second Subscribe"); from != 3 {
		t.Fatalf("second Subscribe from_offset = %d, want 3", from)
	}
	if next := wait_for_value(t, reconnects, "OnReconnect nextOffset"); next != 3 {
		t.Fatalf("OnReconnect nextOffset = %d, want 3", next)
	}

	cancel()
	if err := wait_result(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if extra := drain_offsets(got); len(extra) != 0 {
		t.Fatalf("handler saw tokens more than once: %v", extra)
	}
	if calls := api.calls(); calls != 2 {
		t.Fatalf("Subscribe calls = %d, want 2", calls)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(streams) != 2 {
		t.Fatalf("recorded streams = %d, want 2", len(streams))
	}
	for i, st := range streams {
		if got := st.closes.Load(); got != 1 {
			t.Errorf("stream %d Close calls = %d, want 1", i, got)
		}
	}
}

// Ack must be sent once per handled batch with the highest offset, and only
// when a ConsumerID is configured.
func TestAckSentWithHighestOffset(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	acks := make(chan *v1.AckRequest, 8)
	api := &fakeAPI{
		handle: func(sctx context.Context, call int, req *v1.SubscribeRequest) (Stream, error) {
			if id := req.GetConsumerId(); id != "consumer-1" {
				t.Errorf("Subscribe call %d: ConsumerId = %q, want consumer-1", call, id)
			}
			switch call {
			case 1:
				return new_test_stream(sctx, false, io.EOF, opened_event(1), batch_event(1, 2), batch_event(3)), nil
			case 2:
				if from := req.GetFromOffset(); from != 4 {
					t.Errorf("second Subscribe: from_offset = %d, want 4", from)
				}
				return new_test_stream(sctx, true, nil, opened_event(4)), nil
			default:
				return nil, fmt.Errorf("unexpected Subscribe call %d", call)
			}
		},
		ackFn: func(_ context.Context, req *v1.AckRequest) (*v1.AckResponse, error) {
			acks <- req
			return &v1.AckResponse{AckedOffset: req.GetOffset()}, nil
		},
	}

	cfg := test_config("acks")
	cfg.ConsumerID = "consumer-1"
	got := make(chan uint64, 64)
	sub := NewSubscriber(api, cfg)
	done := run_subscriber(t, ctx, sub, collecting_handler(got))

	if offsets := wait_offsets(t, got, 3); !slices.Equal(offsets, []uint64{1, 2, 3}) {
		t.Fatalf("handler offsets = %v, want [1 2 3]", offsets)
	}
	var acked []uint64
	for len(acked) < 2 {
		acked = append(acked, wait_for_value(t, acks, "ack").GetOffset())
	}

	cancel()
	if err := wait_result(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if !slices.Equal(acked, []uint64{2, 3}) {
		t.Fatalf("acked offsets = %v, want [2 3]", acked)
	}
}

func TestNoAcksWithoutConsumerID(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	secondCall := make(chan struct{}, 1)
	api := &fakeAPI{handle: func(sctx context.Context, call int, req *v1.SubscribeRequest) (Stream, error) {
		switch call {
		case 1:
			return new_test_stream(sctx, false, io.EOF, opened_event(1), batch_event(1, 2)), nil
		case 2:
			secondCall <- struct{}{}
			return new_test_stream(sctx, true, nil, opened_event(3)), nil
		default:
			return nil, fmt.Errorf("unexpected Subscribe call %d", call)
		}
	}}

	got := make(chan uint64, 64)
	sub := NewSubscriber(api, test_config("no-acks"))
	done := run_subscriber(t, ctx, sub, collecting_handler(got))

	wait_offsets(t, got, 2)
	wait_for_value(t, secondCall, "second Subscribe call")
	cancel()
	if err := wait_result(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if acks := api.ack_requests(); len(acks) != 0 {
		t.Fatalf("Ack calls = %d, want 0 without ConsumerID", len(acks))
	}
}

// The server's SubscribeOpened.resume_from must override the requested offset
// when a resume point was trimmed, and CursorExpired must reach the callback.
func TestCursorExpiredAndOpenedAdjustment(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cursorExpired := make(chan *v1.CursorExpired, 1)
	opened := make(chan uint64, 2)
	secondFrom := make(chan uint64, 1)
	api := &fakeAPI{handle: func(sctx context.Context, call int, req *v1.SubscribeRequest) (Stream, error) {
		switch call {
		case 1:
			if from := req.GetFromOffset(); from != 3 {
				t.Errorf("first Subscribe: from_offset = %d, want 3", from)
			}
			return new_test_stream(sctx, false, io.EOF,
				opened_event(5),
				cursor_expired_event(3, 5, 2),
			), nil
		case 2:
			secondFrom <- req.GetFromOffset()
			return new_test_stream(sctx, true, nil, opened_event(5)), nil
		default:
			return nil, fmt.Errorf("unexpected Subscribe call %d", call)
		}
	}}

	cfg := test_config("trimmed")
	cfg.FromOffset = 3
	cfg.OnOpened = func(op *v1.SubscribeOpened) { opened <- op.GetResumeFrom() }
	cfg.OnCursorExpired = func(ce *v1.CursorExpired) { cursorExpired <- ce }

	handler := func(context.Context, []*v1.Token) error {
		t.Error("handler called, but all requested tokens were trimmed")
		return nil
	}
	sub := NewSubscriber(api, cfg)
	done := run_subscriber(t, ctx, sub, handler)

	if got := wait_for_value(t, cursorExpired, "cursor expired callback"); got.GetRequestedFrom() != 3 ||
		got.GetEarliestOffset() != 5 || got.GetSkipped() != 2 {
		t.Fatalf("CursorExpired = %+v, want requested 3, earliest 5, skipped 2", got)
	}
	if resume := wait_for_value(t, opened, "opened callback"); resume != 5 {
		t.Fatalf("opened resume_from = %d, want 5", resume)
	}
	if from := wait_for_value(t, secondFrom, "second Subscribe"); from != 5 {
		t.Fatalf("second Subscribe from_offset = %d, want 5 (resume_from from opened)", from)
	}

	cancel()
	if err := wait_result(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
}

// A server-side resume point behind the requested offset (for example after a
// restart) must reset the local cursor instead of keeping it ahead.
func TestOpenedResumePointBehindRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	secondFrom := make(chan uint64, 1)
	api := &fakeAPI{handle: func(sctx context.Context, call int, req *v1.SubscribeRequest) (Stream, error) {
		switch call {
		case 1:
			if from := req.GetFromOffset(); from != 10 {
				t.Errorf("first Subscribe: from_offset = %d, want 10", from)
			}
			return new_test_stream(sctx, false, io.EOF, opened_event(3), batch_event(3, 4)), nil
		case 2:
			secondFrom <- req.GetFromOffset()
			return new_test_stream(sctx, true, nil, opened_event(5)), nil
		default:
			return nil, fmt.Errorf("unexpected Subscribe call %d", call)
		}
	}}

	cfg := test_config("reset")
	cfg.FromOffset = 10
	got := make(chan uint64, 64)
	sub := NewSubscriber(api, cfg)
	done := run_subscriber(t, ctx, sub, collecting_handler(got))

	if offsets := wait_offsets(t, got, 2); !slices.Equal(offsets, []uint64{3, 4}) {
		t.Fatalf("handler offsets = %v, want [3 4]", offsets)
	}
	if from := wait_for_value(t, secondFrom, "second Subscribe"); from != 5 {
		t.Fatalf("second Subscribe from_offset = %d, want 5", from)
	}

	cancel()
	if err := wait_result(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
}

func TestNonRetryableErrorsStopRun(t *testing.T) {
	codes := []connect.Code{
		connect.CodeInvalidArgument,
		connect.CodeNotFound,
		connect.CodePermissionDenied,
		connect.CodeUnauthenticated,
		connect.CodeUnimplemented,
	}
	for _, code := range codes {
		t.Run(code.String(), func(t *testing.T) {
			api := &fakeAPI{handle: func(context.Context, int, *v1.SubscribeRequest) (Stream, error) {
				return nil, connect.NewError(code, "permanent failure")
			}}
			cfg := test_config("permanent")
			cfg.ReconnectMaxAttempts = 5
			cfg.OnReconnect = func(int, error, uint64) {
				t.Error("unexpected reconnect after a non-retryable error")
			}
			sub := NewSubscriber(api, cfg)
			done := run_subscriber(t, context.Background(), sub, noop_handler)

			err := wait_result(t, done)
			if err == nil {
				t.Fatal("Run returned nil, want an error")
			}
			if got := connect.CodeOf(err); got != code {
				t.Fatalf("error code = %v, want %v (err: %v)", got, code, err)
			}
			if calls := api.calls(); calls != 1 {
				t.Fatalf("Subscribe calls = %d, want 1", calls)
			}
		})
	}
}

func TestNonRetryableStreamErrorStopsRun(t *testing.T) {
	api := &fakeAPI{handle: func(sctx context.Context, _ int, _ *v1.SubscribeRequest) (Stream, error) {
		return new_test_stream(sctx, false, connect.NewError(connect.CodePermissionDenied, "denied"),
			opened_event(1), batch_event(1)), nil
	}}
	cfg := test_config("denied")
	cfg.ReconnectMaxAttempts = 5
	sub := NewSubscriber(api, cfg)
	done := run_subscriber(t, context.Background(), sub, noop_handler)

	err := wait_result(t, done)
	if got := connect.CodeOf(err); got != connect.CodePermissionDenied {
		t.Fatalf("error code = %v, want permission_denied (err: %v)", got, err)
	}
	if calls := api.calls(); calls != 1 {
		t.Fatalf("Subscribe calls = %d, want 1", calls)
	}
}

func TestTransientErrorsAreRetried(t *testing.T) {
	transient := []struct {
		name string
		err  error
	}{
		{"io.EOF", io.EOF},
		{"unavailable", connect.NewError(connect.CodeUnavailable, "down")},
		{"deadline exceeded", connect.NewError(connect.CodeDeadlineExceeded, "slow")},
		{"canceled by server while parent alive", connect.NewError(connect.CodeCanceled, "reset by peer")},
		{"unknown", connect.NewError(connect.CodeUnknown, "???")},
		{"resource exhausted", connect.NewError(connect.CodeResourceExhausted, "slow down")},
		{"aborted", connect.NewError(connect.CodeAborted, "retry")},
		{"internal", connect.NewError(connect.CodeInternal, "bug")},
		{"network", errors.New("dial tcp 127.0.0.1:9090: connect: connection refused")},
	}
	for _, tc := range transient {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			openedAgain := make(chan struct{}, 1)
			api := &fakeAPI{handle: func(sctx context.Context, call int, req *v1.SubscribeRequest) (Stream, error) {
				if call == 1 {
					return nil, tc.err
				}
				openedAgain <- struct{}{}
				return new_test_stream(sctx, true, nil, opened_event(1)), nil
			}}

			sub := NewSubscriber(api, test_config("transient"))
			done := run_subscriber(t, ctx, sub, noop_handler)

			wait_for_value(t, openedAgain, "Subscribe retry")
			cancel()
			if err := wait_result(t, done); !errors.Is(err, context.Canceled) {
				t.Fatalf("Run error = %v, want context.Canceled", err)
			}
			if calls := api.calls(); calls != 2 {
				t.Fatalf("Subscribe calls = %d, want 2 (one failure, one retry)", calls)
			}
		})
	}
}

func TestReconnectMaxAttempts(t *testing.T) {
	attempts := make(chan int, 8)
	api := &fakeAPI{handle: func(context.Context, int, *v1.SubscribeRequest) (Stream, error) {
		return nil, connect.NewError(connect.CodeUnavailable, "down")
	}}
	cfg := test_config("cap")
	cfg.ReconnectMaxAttempts = 3
	cfg.OnReconnect = func(attempt int, _ error, _ uint64) { attempts <- attempt }

	sub := NewSubscriber(api, cfg)
	done := run_subscriber(t, context.Background(), sub, noop_handler)
	err := wait_result(t, done)

	if err == nil {
		t.Fatal("Run returned nil, want an error after exhausting reconnect attempts")
	}
	if got := connect.CodeOf(err); got != connect.CodeUnavailable {
		t.Fatalf("error code = %v, want unavailable (err: %v)", got, err)
	}
	if calls := api.calls(); calls != 4 {
		t.Fatalf("Subscribe calls = %d, want 4 (initial attempt + 3 reconnects)", calls)
	}
	var gotAttempts []int
	for len(gotAttempts) < 3 {
		gotAttempts = append(gotAttempts, wait_for_value(t, attempts, "OnReconnect attempt"))
	}
	if !slices.Equal(gotAttempts, []int{1, 2, 3}) {
		t.Fatalf("OnReconnect attempts = %v, want [1 2 3]", gotAttempts)
	}
}

// A successful SubscribeOpened resets the reconnect counter, so a flapping
// server is retried indefinitely even when ReconnectMaxAttempts is small.
func TestAttemptCounterResetsAfterOpened(t *testing.T) {
	api := &fakeAPI{handle: func(sctx context.Context, call int, _ *v1.SubscribeRequest) (Stream, error) {
		switch call {
		case 1:
			return nil, connect.NewError(connect.CodeUnavailable, "first failure")
		case 2:
			return new_test_stream(sctx, false, io.EOF, opened_event(1)), nil
		default:
			return nil, connect.NewError(connect.CodeUnavailable, "later failure")
		}
	}}

	cfg := test_config("flapping")
	cfg.ReconnectMaxAttempts = 2
	sub := NewSubscriber(api, cfg)
	done := run_subscriber(t, context.Background(), sub, noop_handler)
	err := wait_result(t, done)

	if got := connect.CodeOf(err); got != connect.CodeUnavailable {
		t.Fatalf("error code = %v, want unavailable (err: %v)", got, err)
	}
	// call 1 fails (attempt 1), call 2 opens and then EOFs (attempt reset, then
	// 1 again), call 3 fails (attempt 2), call 4 fails (attempt 3 > 2).
	if calls := api.calls(); calls != 4 {
		t.Fatalf("Subscribe calls = %d, want 4 (counter must reset after opened)", calls)
	}
}

func TestContextCancellation(t *testing.T) {
	t.Run("before run", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		api := &fakeAPI{handle: func(context.Context, int, *v1.SubscribeRequest) (Stream, error) {
			t.Error("Subscribe called even though context was already canceled")
			return nil, io.EOF
		}}
		sub := NewSubscriber(api, test_config("cancel"))
		done := run_subscriber(t, ctx, sub, noop_handler)

		if err := wait_result(t, done); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
		if calls := api.calls(); calls != 0 {
			t.Fatalf("Subscribe calls = %d, want 0", calls)
		}
	})

	t.Run("while streaming", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		opened := make(chan struct{}, 1)
		api := &fakeAPI{handle: func(sctx context.Context, _ int, _ *v1.SubscribeRequest) (Stream, error) {
			return new_test_stream(sctx, true, nil, opened_event(1)), nil
		}}
		cfg := test_config("cancel")
		cfg.OnOpened = func(*v1.SubscribeOpened) { opened <- struct{}{} }

		sub := NewSubscriber(api, cfg)
		done := run_subscriber(t, ctx, sub, noop_handler)

		wait_for_value(t, opened, "opened event")
		cancel()
		if err := wait_result(t, done); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
	})
}

func TestSimulateDropAfterReconnectsWithoutGaps(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	acks := make(chan uint64, 8)
	secondFrom := make(chan uint64, 1)
	api := &fakeAPI{
		handle: func(sctx context.Context, call int, req *v1.SubscribeRequest) (Stream, error) {
			switch call {
			case 1:
				return new_test_stream(sctx, true, nil, opened_event(1), batch_event(1, 2)), nil
			case 2:
				secondFrom <- req.GetFromOffset()
				return new_test_stream(sctx, true, nil, opened_event(3), batch_event(3, 4), batch_event(5, 6)), nil
			default:
				return nil, fmt.Errorf("unexpected Subscribe call %d", call)
			}
		},
		ackFn: func(_ context.Context, req *v1.AckRequest) (*v1.AckResponse, error) {
			acks <- req.GetOffset()
			return &v1.AckResponse{AckedOffset: req.GetOffset()}, nil
		},
	}

	cfg := test_config("demo")
	cfg.ConsumerID = "demo-consumer"
	cfg.SimulateDropAfter = 2
	got := make(chan uint64, 64)
	sub := NewSubscriber(api, cfg)
	done := run_subscriber(t, ctx, sub, collecting_handler(got))

	offsets := wait_offsets(t, got, 6)
	if !slices.Equal(offsets, []uint64{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("handler offsets = %v, want [1 2 3 4 5 6]", offsets)
	}
	if from := wait_for_value(t, secondFrom, "second Subscribe"); from != 3 {
		t.Fatalf("second Subscribe from_offset = %d, want 3", from)
	}

	cancel()
	if err := wait_result(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if calls := api.calls(); calls != 2 {
		t.Fatalf("Subscribe calls = %d, want 2", calls)
	}
	var acked []uint64
	for len(acked) < 2 {
		acked = append(acked, wait_for_value(t, acks, "ack"))
	}
	if !slices.Equal(acked, []uint64{2, 4}) {
		t.Fatalf("acked offsets = %v, want [2 4]", acked)
	}
}

func TestHandlerErrorStopsRun(t *testing.T) {
	handlerErr := errors.New("application failed")
	api := &fakeAPI{handle: func(sctx context.Context, _ int, _ *v1.SubscribeRequest) (Stream, error) {
		return new_test_stream(sctx, false, io.EOF, opened_event(1), batch_event(1)), nil
	}}
	cfg := test_config("handler-error")
	cfg.OnReconnect = func(int, error, uint64) {
		t.Error("unexpected reconnect after a handler error")
	}
	handler := func(context.Context, []*v1.Token) error { return handlerErr }

	sub := NewSubscriber(api, cfg)
	done := run_subscriber(t, context.Background(), sub, handler)
	err := wait_result(t, done)

	if !errors.Is(err, handlerErr) {
		t.Fatalf("Run error = %v, want the handler error", err)
	}
	if calls := api.calls(); calls != 1 {
		t.Fatalf("Subscribe calls = %d, want 1", calls)
	}
}

func TestDuplicateOffsetsNotDeliveredTwice(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	secondCall := make(chan struct{}, 1)
	api := &fakeAPI{handle: func(sctx context.Context, call int, req *v1.SubscribeRequest) (Stream, error) {
		switch call {
		case 1:
			return new_test_stream(sctx, false, io.EOF,
				opened_event(1),
				batch_event(1, 2),
				batch_event(2, 3),
			), nil
		case 2:
			secondCall <- struct{}{}
			if from := req.GetFromOffset(); from != 4 {
				t.Errorf("second Subscribe: from_offset = %d, want 4", from)
			}
			return new_test_stream(sctx, true, nil, opened_event(4)), nil
		default:
			return nil, fmt.Errorf("unexpected Subscribe call %d", call)
		}
	}}

	got := make(chan uint64, 64)
	sub := NewSubscriber(api, test_config("dupes"))
	done := run_subscriber(t, ctx, sub, collecting_handler(got))

	if offsets := wait_offsets(t, got, 3); !slices.Equal(offsets, []uint64{1, 2, 3}) {
		t.Fatalf("handler offsets = %v, want [1 2 3] (offset 2 was replayed)", offsets)
	}
	wait_for_value(t, secondCall, "second Subscribe")
	cancel()
	if err := wait_result(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if extra := drain_offsets(got); len(extra) != 0 {
		t.Fatalf("handler saw duplicate tokens: %v", extra)
	}
}

func TestHeartbeatCallback(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	heartbeats := make(chan *v1.Heartbeat, 1)
	api := &fakeAPI{handle: func(sctx context.Context, _ int, _ *v1.SubscribeRequest) (Stream, error) {
		return new_test_stream(sctx, true, nil, opened_event(1), heartbeat_event(7), batch_event(1)), nil
	}}
	cfg := test_config("heartbeats")
	cfg.OnHeartbeat = func(hb *v1.Heartbeat) { heartbeats <- hb }

	got := make(chan uint64, 64)
	sub := NewSubscriber(api, cfg)
	done := run_subscriber(t, ctx, sub, collecting_handler(got))

	if hb := wait_for_value(t, heartbeats, "heartbeat callback"); hb.GetLatestOffset() != 7 {
		t.Fatalf("heartbeat latest_offset = %d, want 7", hb.GetLatestOffset())
	}
	if offsets := wait_offsets(t, got, 1); !slices.Equal(offsets, []uint64{1}) {
		t.Fatalf("handler offsets = %v, want [1]", offsets)
	}

	cancel()
	if err := wait_result(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
}

func TestAckFailureIsNonFatal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var failFirst atomic.Bool
	failFirst.Store(true)
	acks := make(chan uint64, 8)
	api := &fakeAPI{
		handle: func(sctx context.Context, call int, _ *v1.SubscribeRequest) (Stream, error) {
			switch call {
			case 1:
				return new_test_stream(sctx, false, io.EOF,
					opened_event(1), batch_event(1, 2), batch_event(3, 4)), nil
			case 2:
				return new_test_stream(sctx, true, nil, opened_event(5)), nil
			default:
				return nil, fmt.Errorf("unexpected Subscribe call %d", call)
			}
		},
		ackFn: func(_ context.Context, req *v1.AckRequest) (*v1.AckResponse, error) {
			if failFirst.CompareAndSwap(true, false) {
				return nil, connect.NewError(connect.CodeUnavailable, "ack store unavailable")
			}
			acks <- req.GetOffset()
			return &v1.AckResponse{AckedOffset: req.GetOffset()}, nil
		},
	}

	cfg := test_config("ack-failure")
	cfg.ConsumerID = "consumer-1"
	got := make(chan uint64, 64)
	sub := NewSubscriber(api, cfg)
	done := run_subscriber(t, ctx, sub, collecting_handler(got))

	wait_offsets(t, got, 4)
	if offset := wait_for_value(t, acks, "retried ack"); offset != 4 {
		t.Fatalf("retried ack offset = %d, want 4", offset)
	}

	cancel()
	if err := wait_result(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if reqs := api.ack_requests(); len(reqs) != 2 {
		t.Fatalf("Ack calls = %d, want 2 (first failed, second retried)", len(reqs))
	}
}

func TestConfigValidation(t *testing.T) {
	newAPI := func() *fakeAPI {
		return &fakeAPI{handle: func(context.Context, int, *v1.SubscribeRequest) (Stream, error) {
			return nil, connect.NewError(connect.CodeInvalidArgument, "unexpected Subscribe")
		}}
	}

	cases := []struct {
		name    string
		api     API
		cfg     func() Config
		handler Handler
	}{
		{"nil API", nil, func() Config { return test_config("c") }, noop_handler},
		{"empty channel", newAPI(), func() Config { return test_config("") }, noop_handler},
		{"nil handler", newAPI(), func() Config { return test_config("c") }, nil},
		{"negative min backoff", newAPI(), func() Config {
			cfg := test_config("c")
			cfg.ReconnectMinBackoff = -time.Millisecond
			return cfg
		}, noop_handler},
		{"negative max backoff", newAPI(), func() Config {
			cfg := test_config("c")
			cfg.ReconnectMaxBackoff = -time.Millisecond
			return cfg
		}, noop_handler},
		{"min exceeds max", newAPI(), func() Config {
			return Config{Channel: "c", ReconnectMinBackoff: time.Second, ReconnectMaxBackoff: time.Millisecond}
		}, noop_handler},
		{"negative max attempts", newAPI(), func() Config {
			cfg := test_config("c")
			cfg.ReconnectMaxAttempts = -1
			return cfg
		}, noop_handler},
		{"negative simulate drop", newAPI(), func() Config {
			cfg := test_config("c")
			cfg.SimulateDropAfter = -1
			return cfg
		}, noop_handler},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sub := NewSubscriber(tc.api, tc.cfg())
			done := run_subscriber(t, context.Background(), sub, tc.handler)
			err := wait_result(t, done)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Run error = %v, want ErrInvalidConfig", err)
			}
		})
	}
}

// SimulateDropAfter must interrupt in the middle of a batch, like a real
// connection drop, and replay the undelivered tail exactly once.
func TestSimulateDropSplitsBatchAtThreshold(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	secondFrom := make(chan uint64, 1)
	api := &fakeAPI{handle: func(sctx context.Context, call int, req *v1.SubscribeRequest) (Stream, error) {
		switch call {
		case 1:
			return new_test_stream(sctx, true, nil, opened_event(1), batch_event(1, 2, 3, 4)), nil
		case 2:
			secondFrom <- req.GetFromOffset()
			return new_test_stream(sctx, true, nil, opened_event(3), batch_event(3, 4, 5, 6)), nil
		default:
			return nil, fmt.Errorf("unexpected Subscribe call %d", call)
		}
	}}

	cfg := test_config("split")
	cfg.SimulateDropAfter = 2
	got := make(chan uint64, 64)
	sub := NewSubscriber(api, cfg)
	done := run_subscriber(t, ctx, sub, collecting_handler(got))

	offsets := wait_offsets(t, got, 6)
	if !slices.Equal(offsets, []uint64{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("handler offsets = %v, want [1 2 3 4 5 6]", offsets)
	}
	if from := wait_for_value(t, secondFrom, "second Subscribe"); from != 3 {
		t.Fatalf("second Subscribe from_offset = %d, want 3", from)
	}

	cancel()
	if err := wait_result(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if extra := drain_offsets(got); len(extra) != 0 {
		t.Fatalf("handler saw duplicate tokens: %v", extra)
	}
}
