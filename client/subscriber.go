package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"time"

	connect "connectrpc.com/connect/v2"

	v1 "agent-queue/gen/agentqueue/v1"
)

const (
	defaultReconnectMinBackoff = 100 * time.Millisecond
	defaultReconnectMaxBackoff = 5 * time.Second
)

var (
	// ErrInvalidConfig is returned by Run when its Config or the API is
	// unusable, for example when Channel is empty or a backoff is negative.
	ErrInvalidConfig = errors.New("client: invalid config")
	// ErrNilStream is returned by Run when API.Subscribe reports success but
	// returns a nil Stream.
	ErrNilStream = errors.New("client: nil stream")
	// ErrNilResponse is returned by Run when a Stream yields a nil response
	// without an error.
	ErrNilResponse = errors.New("client: nil response")

	// errSimulatedDrop is the synthetic reconnect trigger used by
	// Config.SimulateDropAfter.
	errSimulatedDrop = errors.New("client: simulated stream drop")
)

// Config configures a Subscriber.
type Config struct {
	// Channel is the queue channel to consume. Required.
	Channel string

	// ConsumerID is a stable consumer identity. It is optional but strongly
	// recommended: when set, every Subscribe call carries it (so the server can
	// resume from the recorded acknowledgement state after a process restart)
	// and successfully handled batches are acknowledged unless AckDisabled is
	// set.
	ConsumerID string

	// FromOffset is the optional inclusive offset used as the resume point
	// before any token has been delivered. 0 lets the server decide (its
	// acknowledgement state for ConsumerID, otherwise the earliest retained
	// token).
	FromOffset uint64

	// MaxBatch requests the maximum number of tokens per batch. 0 uses the
	// server default.
	MaxBatch uint32

	// AckDisabled stops the Subscriber from sending Ack RPCs. By default (the
	// zero value) an Ack is sent after every successfully handled batch, but
	// only when ConsumerID is set. Use this to observe a channel without
	// committing progress.
	AckDisabled bool

	// ReconnectMinBackoff is the initial delay between reconnect attempts.
	// Zero means 100ms; negative values are invalid.
	ReconnectMinBackoff time.Duration

	// ReconnectMaxBackoff caps the exponential backoff delay. Zero means 5s;
	// negative values are invalid.
	ReconnectMaxBackoff time.Duration

	// ReconnectMaxAttempts limits consecutive reconnect attempts made without a
	// successful SubscribeOpened event, after which Run returns the last error.
	// Zero means unlimited.
	ReconnectMaxAttempts int

	// SimulateDropAfter is a testing and demo aid. When positive, the
	// Subscriber deliberately closes the stream after this many tokens have
	// been delivered in total and then reconnects through the normal path. It
	// never skips or duplicates tokens; it only exercises recovery. Zero
	// disables it.
	SimulateDropAfter int

	// Logger receives diagnostic logs. A nil Logger discards them.
	Logger *slog.Logger

	// OnOpened is called for every SubscribeOpened event, after the local
	// cursor has been reconciled with the server's resume point.
	OnOpened func(*v1.SubscribeOpened)

	// OnCursorExpired is called when the server reports that the requested
	// resume point has already been trimmed by retention.
	OnCursorExpired func(*v1.CursorExpired)

	// OnReconnect is called before sleeping and resubscribing after a retryable
	// failure. attempt is 1-based; nextOffset is the from_offset that will be
	// requested in the next Subscribe call (0 means the server decides).
	OnReconnect func(attempt int, err error, nextOffset uint64)

	// OnHeartbeat is called for every Heartbeat event.
	OnHeartbeat func(*v1.Heartbeat)
}

// Handler processes one batch of newly received tokens.
//
// Tokens are delivered exactly once, in ascending offset order, and the library
// does not reuse the slice or its tokens after Handler returns. Returning a
// non-nil error stops Run immediately and returns that error; the batch is not
// acknowledged, so a later run can resume from the last acknowledged offset.
type Handler func(ctx context.Context, tokens []*v1.Token) error

// Subscriber consumes one channel with automatic acknowledgement, resume, and
// reconnection. Create one with NewSubscriber and drive it with Run.
//
// A Subscriber is single-goroutine: Run, the Handler, and all callbacks execute
// on the goroutine that calls Run. Do not call Run concurrently from multiple
// goroutines. Callbacks may issue other RPCs (for example Ack or Publish) on the
// underlying client, but must not call Run recursively.
type Subscriber struct {
	api API
	cfg Config
	log *slog.Logger

	// lastReceived is the highest offset handed to the Handler; it is the
	// source of truth for the next resume point.
	lastReceived uint64
	// lastAcked is the highest offset the server is known to have acknowledged.
	lastAcked uint64
	// requestedFrom is the from_offset sent on the current attempt (0 = unset).
	requestedFrom uint64
	// attempt counts consecutive attempts since the last successful
	// SubscribeOpened event.
	attempt int
	// delivered counts all tokens handed to the Handler since creation.
	delivered int
	// simulatedDrop reports whether Config.SimulateDropAfter has fired.
	simulatedDrop bool
}

// NewSubscriber returns a Subscriber that consumes api according to cfg.
// Defaults and validation are applied by Run.
func NewSubscriber(api API, cfg Config) *Subscriber {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Subscriber{api: api, cfg: cfg, log: logger}
}

// Run consumes the channel until ctx is done or a non-retryable error occurs.
//
// When ctx is canceled Run returns ctx.Err() (normally context.Canceled). Other
// returns mean consumption ended: a permanent stream error, the Handler error,
// exhausted ReconnectMaxAttempts, or invalid configuration (ErrInvalidConfig).
//
// Run mutates only the Subscriber's own state, so calling it again on the same
// Subscriber resumes from the existing cursor. It must not be called
// concurrently with itself.
func (s *Subscriber) Run(ctx context.Context, handler Handler) error {
	if handler == nil {
		return fmt.Errorf("%w: Handler is required", ErrInvalidConfig)
	}
	if err := s.prepare(); err != nil {
		return err
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := s.run_once(ctx, handler)
		if err == nil {
			// Defensive: runOnce only returns on error.
			continue
		}

		var handlerErr *handlerError
		if errors.As(err, &handlerErr) {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return handlerErr.err
		}

		// A canceled parent context is a request to stop, not a stream failure.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if !is_retryable(err) {
			return err
		}

		s.attempt++
		if maxAttempts := s.cfg.ReconnectMaxAttempts; maxAttempts > 0 && s.attempt > maxAttempts {
			return fmt.Errorf("client: giving up after %d reconnect attempts: %w", maxAttempts, err)
		}

		nextOffset, _ := s.resume_offset()
		if s.cfg.OnReconnect != nil {
			s.cfg.OnReconnect(s.attempt, err, nextOffset)
		}
		delay := s.backoff(s.attempt)
		s.log.Warn("subscribe stream interrupted; reconnecting",
			"channel", s.cfg.Channel,
			"attempt", s.attempt,
			"resume_from", nextOffset,
			"backoff", delay,
			"err", err,
		)
		if !sleep_ctx(ctx, delay) {
			return ctx.Err()
		}
	}
}

// runOnce runs a single Subscribe attempt. It returns nil only in the defensive
// "should not happen" case; every other return is an error.
func (s *Subscriber) run_once(ctx context.Context, handler Handler) error {
	req := s.subscribe_request()
	stream, err := s.api.Subscribe(ctx, req)
	if err != nil {
		return fmt.Errorf("client: subscribe: %w", err)
	}
	if stream == nil {
		return ErrNilStream
	}
	defer func() {
		if cerr := stream.Close(); cerr != nil {
			s.log.Debug("closing subscribe stream", "channel", s.cfg.Channel, "err", cerr)
		}
	}()

	for {
		resp, err := stream.Receive()
		if err != nil {
			return fmt.Errorf("client: receive: %w", err)
		}
		if resp == nil {
			return ErrNilResponse
		}
		switch ev := resp.GetEvent().(type) {
		case *v1.SubscribeResponse_Opened:
			s.handle_opened(ev.Opened)
		case *v1.SubscribeResponse_Batch:
			if err := s.handle_batch(ctx, ev.Batch, handler); err != nil {
				return err
			}
		case *v1.SubscribeResponse_Heartbeat:
			if s.cfg.OnHeartbeat != nil {
				s.cfg.OnHeartbeat(ev.Heartbeat)
			}
		case *v1.SubscribeResponse_CursorExpired:
			expired := ev.CursorExpired
			s.log.Warn("cursor expired; discarded tokens were trimmed by retention",
				"channel", s.cfg.Channel,
				"requested_from", expired.GetRequestedFrom(),
				"earliest_offset", expired.GetEarliestOffset(),
				"skipped", expired.GetSkipped(),
			)
			if s.cfg.OnCursorExpired != nil {
				s.cfg.OnCursorExpired(expired)
			}
		default:
			s.log.Debug("ignoring empty subscribe event", "channel", s.cfg.Channel)
		}
	}
}

// subscribeRequest builds the SubscribeRequest for the next attempt and records
// the requested resume point for SubscribeOpened reconciliation.
func (s *Subscriber) subscribe_request() *v1.SubscribeRequest {
	req := &v1.SubscribeRequest{
		Channel:    s.cfg.Channel,
		ConsumerId: s.cfg.ConsumerID,
		MaxBatch:   s.cfg.MaxBatch,
	}
	from, ok := s.resume_offset()
	if ok {
		req.FromOffset = &from
	}
	s.requestedFrom = from
	return req
}

// resumeOffset returns the inclusive offset to request next. ok is false when
// no explicit resume point should be sent and the server should decide.
func (s *Subscriber) resume_offset() (offset uint64, ok bool) {
	if s.lastReceived > 0 {
		return s.lastReceived + 1, true
	}
	if s.cfg.FromOffset > 0 {
		return s.cfg.FromOffset, true
	}
	return 0, false
}

// handleOpened reconciles the local cursor with the server's resume point and
// notifies the caller. A successful open also ends any reconnect streak.
func (s *Subscriber) handle_opened(op *v1.SubscribeOpened) {
	s.attempt = 0
	if op == nil {
		return
	}

	if resume := op.GetResumeFrom(); resume != s.requestedFrom {
		previous := s.lastReceived
		if resume > 0 {
			s.lastReceived = resume - 1
		} else {
			s.lastReceived = 0
		}
		// The server's acknowledgement state is authoritative after a cursor
		// reset (a retry may be the first thing that re-creates a trimmed or
		// restarted channel). Adopt it so acks are not suppressed by stale
		// local state.
		s.lastAcked = op.GetAckedOffset()
		s.log.Info("server adjusted resume point",
			"channel", s.cfg.Channel,
			"requested_from", s.requestedFrom,
			"resume_from", resume,
			"truncated", op.GetTruncated(),
			"previous_last_received", previous,
		)
	} else if acked := op.GetAckedOffset(); acked > s.lastAcked {
		s.lastAcked = acked
	}

	if s.cfg.OnOpened != nil {
		s.cfg.OnOpened(op)
	}
}

// handleBatch filters already-delivered tokens, hands new ones to the Handler,
// acks the batch, and triggers the optional simulated drop.
func (s *Subscriber) handle_batch(ctx context.Context, batch *v1.TokenBatch, handler Handler) error {
	tokens := batch.GetTokens()
	if len(tokens) == 0 {
		return nil
	}

	// Filter tokens the Handler has already seen. prev is the cursor as the
	// batch is scanned, so duplicates inside one batch are dropped too.
	fresh := make([]*v1.Token, 0, len(tokens))
	prev := s.lastReceived
	for _, tok := range tokens {
		if tok == nil {
			continue
		}
		offset := tok.GetOffset()
		if offset <= prev {
			// A reconnect must never make the Handler see the same offset
			// twice, even if a server or proxy replays a batch.
			s.log.Debug("ignoring duplicate token",
				"channel", s.cfg.Channel,
				"offset", offset,
				"last_received", prev,
			)
			continue
		}
		if offset > prev+1 {
			s.log.Warn("token stream has a gap",
				"channel", s.cfg.Channel,
				"last_received", prev,
				"received_offset", offset,
			)
		}
		fresh = append(fresh, tok)
		prev = offset
	}
	if len(fresh) == 0 {
		return nil
	}

	// SimulateDropAfter deliberately interrupts the stream after a fixed number
	// of delivered tokens. When the threshold falls inside this batch, deliver
	// only the tokens up to it: the rest is requested again on reconnect, which
	// exercises exactly the same path as a real mid-batch network failure.
	deliver := fresh
	if !s.simulatedDrop && s.cfg.SimulateDropAfter > 0 {
		if remaining := s.cfg.SimulateDropAfter - s.delivered; remaining > 0 && remaining < len(fresh) {
			deliver = fresh[:remaining]
		}
	}

	if err := handler(ctx, deliver); err != nil {
		return &handlerError{err: err}
	}
	s.lastReceived = deliver[len(deliver)-1].GetOffset()
	s.delivered += len(deliver)

	if s.ack_enabled() {
		s.send_ack(ctx, s.lastReceived)
	}

	if !s.simulatedDrop && s.cfg.SimulateDropAfter > 0 && s.delivered >= s.cfg.SimulateDropAfter {
		s.simulatedDrop = true
		s.log.Info("simulating a mid-stream drop",
			"channel", s.cfg.Channel,
			"delivered", s.delivered,
			"resume_from", s.lastReceived+1,
		)
		return errSimulatedDrop
	}
	return nil
}

func (s *Subscriber) ack_enabled() bool {
	return s.cfg.ConsumerID != "" && !s.cfg.AckDisabled
}

// sendAck records offset for the configured consumer. Failures are logged and
// ignored: acknowledgements are monotonic, so a later batch retries a higher
// offset, and at-least-once delivery is preserved by the resume cursor anyway.
func (s *Subscriber) send_ack(ctx context.Context, offset uint64) {
	if offset <= s.lastAcked {
		return
	}
	resp, err := s.api.Ack(ctx, &v1.AckRequest{
		Channel:    s.cfg.Channel,
		ConsumerId: s.cfg.ConsumerID,
		Offset:     offset,
	})
	if err != nil {
		s.log.Warn("ack failed; will retry on a later batch",
			"channel", s.cfg.Channel,
			"consumer_id", s.cfg.ConsumerID,
			"offset", offset,
			"err", err,
		)
		return
	}
	s.lastAcked = offset
	if resp != nil && resp.GetAckedOffset() > s.lastAcked {
		s.lastAcked = resp.GetAckedOffset()
	}
	s.log.Debug("acknowledged",
		"channel", s.cfg.Channel,
		"consumer_id", s.cfg.ConsumerID,
		"offset", s.lastAcked,
	)
}

// prepare validates the configuration and applies defaults. It is idempotent so
// a Subscriber can be reused across Run calls.
func (s *Subscriber) prepare() error {
	if s.api == nil {
		return fmt.Errorf("%w: API is nil", ErrInvalidConfig)
	}
	if s.cfg.Channel == "" {
		return fmt.Errorf("%w: Channel is required", ErrInvalidConfig)
	}
	switch {
	case s.cfg.ReconnectMinBackoff < 0:
		return fmt.Errorf("%w: ReconnectMinBackoff must not be negative", ErrInvalidConfig)
	case s.cfg.ReconnectMaxBackoff < 0:
		return fmt.Errorf("%w: ReconnectMaxBackoff must not be negative", ErrInvalidConfig)
	case s.cfg.ReconnectMaxAttempts < 0:
		return fmt.Errorf("%w: ReconnectMaxAttempts must not be negative", ErrInvalidConfig)
	case s.cfg.SimulateDropAfter < 0:
		return fmt.Errorf("%w: SimulateDropAfter must not be negative", ErrInvalidConfig)
	}
	if s.cfg.ReconnectMinBackoff == 0 {
		s.cfg.ReconnectMinBackoff = defaultReconnectMinBackoff
	}
	if s.cfg.ReconnectMaxBackoff == 0 {
		s.cfg.ReconnectMaxBackoff = defaultReconnectMaxBackoff
	}
	if s.cfg.ReconnectMinBackoff > s.cfg.ReconnectMaxBackoff {
		return fmt.Errorf("%w: ReconnectMinBackoff (%s) exceeds ReconnectMaxBackoff (%s)",
			ErrInvalidConfig, s.cfg.ReconnectMinBackoff, s.cfg.ReconnectMaxBackoff)
	}
	return nil
}

// backoff returns the jittered exponential delay for the given 1-based attempt.
func (s *Subscriber) backoff(attempt int) time.Duration {
	minDelay := s.cfg.ReconnectMinBackoff
	maxDelay := s.cfg.ReconnectMaxBackoff

	delay := minDelay
	for i := 1; i < attempt && delay < maxDelay; i++ {
		if delay > maxDelay/2 {
			delay = maxDelay
			break
		}
		delay *= 2
	}
	if delay > maxDelay {
		delay = maxDelay
	}

	// Jitter in [delay/2, delay] to avoid synchronized reconnect storms.
	span := delay - delay/2
	if span <= 0 {
		return delay
	}
	return delay/2 + time.Duration(rand.Int64N(int64(span)+1))
}

// is_retryable reports whether a stream failure is worth reconnecting for.
// Permanent API errors are returned to the caller immediately; everything else
// (including plain network errors, which carry no Connect code) is transient.
func is_retryable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrNilStream) || errors.Is(err, ErrNilResponse) {
		return false
	}
	if errors.Is(err, io.EOF) {
		return true
	}
	switch connect.CodeOf(err) {
	case connect.CodeUnknown,
		connect.CodeUnavailable,
		connect.CodeDeadlineExceeded,
		connect.CodeCanceled,
		connect.CodeResourceExhausted,
		connect.CodeAborted,
		connect.CodeInternal:
		return true
	default:
		return false
	}
}

// sleep_ctx sleeps for d, returning false if ctx is done first.
func sleep_ctx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// handlerError distinguishes an application Handler failure from a stream
// failure so Run returns it instead of treating it as retryable.
type handlerError struct {
	err error
}

func (e *handlerError) Error() string {
	return "client: handler: " + e.err.Error()
}

func (e *handlerError) Unwrap() error {
	return e.err
}
