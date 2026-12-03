package queue

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "agent-queue/gen/agentqueue/v1"
	"agent-queue/gen/agentqueue/v1/v1connect"
	"agent-queue/internal/store"
)

// Subscribe implements the resumable server-streaming subscribe RPC.
//
// The stream opens with SubscribeOpened, followed by CursorExpired when the
// requested resume point was trimmed away. Tokens are then delivered in
// contiguous, in-order TokenBatch frames; an idle stream emits Heartbeat
// events at the configured interval. The handler returns only when the client
// disconnects, the server shuts down, or the store fails.
func (s *Service) Subscribe(
	ctx context.Context,
	req *v1.SubscribeRequest,
	stream v1connect.QueueServiceSubscribeServerStream,
) error {
	channel := req.GetChannel()
	if err := store.ValidateChannelName(channel); err != nil {
		return connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	consumerID := req.GetConsumerId()
	if consumerID != "" {
		if err := store.ValidateConsumerID(consumerID); err != nil {
			return connect.NewError(connect.CodeInvalidArgument, err.Error())
		}
	}
	haveExplicitFrom := req.FromOffset != nil
	explicitFrom := req.GetFromOffset()
	if haveExplicitFrom && explicitFrom == 0 {
		return connect.Errorf(connect.CodeInvalidArgument, "from_offset must be at least 1 when set")
	}
	maxBatch := s.effective_max_batch(req.GetMaxBatch())
	heartbeatInterval := s.cfg.HeartbeatInterval

	// Subscribing must work before the first publish, so auto-create the
	// channel with the server's default retention policy.
	if _, err := s.store.EnsureChannel(ctx, channel, s.cfg.DefaultChannelConfig); err != nil {
		return s.map_store_error("EnsureChannel", err)
	}
	info, err := s.store.Info(ctx, channel)
	if err != nil {
		return s.map_store_error("Info", err)
	}

	var ackedOffset uint64
	ackKnown := false
	if consumerID != "" {
		ackedOffset, ackKnown, err = s.store.AckedOffset(ctx, channel, consumerID)
		if err != nil {
			return s.map_store_error("AckedOffset", err)
		}
	}

	// Resume precedence: explicit from_offset, then the consumer's recorded
	// acknowledgement, then the oldest retained token (or the next offset for
	// an empty channel). The store only reports acked == 0 when unknown, but
	// ackKnown is authoritative.
	requested := start_offset(info, explicitFrom, haveExplicitFrom, ackedOffset, ackKnown)
	originalRequested := requested

	// Two distinct situations force the stream to start somewhere other than
	// the requested offset:
	//
	//  1. The requested offset is below the retention window and tokens are
	//     still retained: restart at the earliest retained token.
	//  2. The requested offset refers to history that has been trimmed away
	//     completely (nothing retained, but offsets were already assigned).
	//     There is nothing to replay, so delivery can only restart at the next
	//     offset to be assigned (latest+1). The gap is still reported as
	//     truncation, otherwise the client would be told it resumes at the
	//     requested offset and would then silently miss the unavailable
	//     tokens (or think the gap between its cursor and the delivered offset
	//     is lost data without notice).
	//
	// Both cases are announced through SubscribeOpened.truncated and a
	// CursorExpired event; cursorEarliestOffset is the earliest offset that is
	// still retained (0 when nothing is retained).
	truncated := false
	var cursorEarliestOffset uint64
	switch {
	case info.EarliestOffset > 0 && requested < info.EarliestOffset:
		truncated = true
		cursorEarliestOffset = info.EarliestOffset
		requested = info.EarliestOffset
	case info.Count == 0 && info.LatestOffset > 0 && requested <= info.LatestOffset:
		truncated = true
		requested = increment_offset(info.LatestOffset)
	}
	// A request ahead of the channel (for example a stale client cursor) is
	// clamped to the next offset to be assigned; nothing needs to be replayed.
	requested = clamp_to_next(requested, info.LatestOffset)

	if err := stream.SendHeaders(); err != nil {
		return fmt.Errorf("queue: send subscribe headers: %w", err)
	}
	opened := &v1.SubscribeOpened{
		Channel:             channel,
		ConsumerId:          consumerID,
		ResumeFrom:          requested,
		EarliestOffset:      info.EarliestOffset,
		LatestOffset:        info.LatestOffset,
		AckedOffset:         ackedOffset,
		Truncated:           truncated,
		MaxBatch:            maxBatch,
		HeartbeatIntervalMs: heartbeat_interval_millis(heartbeatInterval),
	}
	if err := send_event(stream, &v1.SubscribeResponse{
		Event: &v1.SubscribeResponse_Opened{Opened: opened},
	}, "opened"); err != nil {
		return err
	}
	if truncated {
		skipped := uint64(0)
		if requested > originalRequested {
			skipped = requested - originalRequested
		}
		if err := send_event(stream, &v1.SubscribeResponse{
			Event: &v1.SubscribeResponse_CursorExpired{CursorExpired: &v1.CursorExpired{
				RequestedFrom:  originalRequested,
				EarliestOffset: cursorEarliestOffset,
				Skipped:        skipped,
			}},
		}, "cursor expired"); err != nil {
			return err
		}
	}

	return s.stream(ctx, channel, requested, maxBatch, heartbeatInterval, stream)
}

// start_offset computes the first offset the stream should try to deliver.
// explicit wins when present; otherwise the consumer acknowledgement decides
// when known; otherwise the oldest retained token, or the next offset for an
// empty channel.
func start_offset(info store.ChannelInfo, explicit uint64, haveExplicit bool, acked uint64, ackKnown bool) uint64 {
	if haveExplicit {
		return explicit
	}
	if ackKnown {
		return increment_offset(acked)
	}
	if info.EarliestOffset > 0 {
		return info.EarliestOffset
	}
	return increment_offset(info.LatestOffset)
}

// clamp_to_next clamps a resume point that is ahead of the channel to latest+1.
func clamp_to_next(requested, latest uint64) uint64 {
	if next := increment_offset(latest); requested > next {
		return next
	}
	return requested
}

// increment_offset returns offset+1 without wrapping at the maximum uint64.
func increment_offset(offset uint64) uint64 {
	if offset == math.MaxUint64 {
		return offset
	}
	return offset + 1
}

// heartbeat_interval_millis reports the heartbeat interval in milliseconds,
// rounding sub-millisecond intervals up so clients never see a zero interval.
func heartbeat_interval_millis(interval time.Duration) int64 {
	millis := interval.Milliseconds()
	if millis < 1 {
		return 1
	}
	return millis
}

// stream is the delivery loop: drain retained tokens, then wait for a wakeup,
// a heartbeat timer tick, or context cancellation.
func (s *Service) stream(
	ctx context.Context,
	channel string,
	next uint64,
	maxBatch uint32,
	heartbeatInterval time.Duration,
	stream v1connect.QueueServiceSubscribeServerStream,
) error {
	readMax := int(maxBatch)
	if readMax < 1 {
		readMax = 1
	}
	heartbeat := time.NewTimer(heartbeatInterval)
	defer heartbeat.Stop()

	for {
		tokens, err := s.store.Read(ctx, channel, next, readMax)
		if err != nil {
			return s.stream_error(ctx, "Read", err)
		}
		if len(tokens) == 0 {
			// Register the watch before the final read so an append racing
			// with registration is either seen by the read or reported by the
			// watch channel; this closes the lost-wakeup window.
			watch, err := s.store.Watch(channel)
			if err != nil {
				return s.stream_error(ctx, "Watch", err)
			}
			tokens, err = s.store.Read(ctx, channel, next, readMax)
			if err != nil {
				return s.stream_error(ctx, "Read", err)
			}
			if len(tokens) == 0 {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-watch:
					// New data may be available; loop and read it.
					continue
				case <-heartbeat.C:
					if err := s.send_heartbeat(ctx, channel, stream); err != nil {
						return err
					}
					heartbeat.Reset(heartbeatInterval)
					continue
				}
			}
		}

		batch, lastOffset, ok := next_batch(channel, next, tokens, s.logger)
		if !ok {
			return s.internal_error("Read", fmt.Errorf("store returned no deliverable tokens for offsets >= %d", next))
		}
		if err := send_event(stream, &v1.SubscribeResponse{
			Event: &v1.SubscribeResponse_Batch{Batch: batch},
		}, "token batch"); err != nil {
			return err
		}
		// A successful send resets the idle timer: heartbeats only fire while
		// the stream has nothing to deliver.
		next = lastOffset
		heartbeat.Reset(heartbeatInterval)
	}
}

// next_batch converts a store read into the next TokenBatch frame and returns
// the offset that must be delivered after it. It enforces the stream invariant
// that offsets are strictly increasing and gap-free across frames; a conforming
// store never triggers the filtering below, but it keeps a misbehaving store
// from producing duplicates on the wire.
func next_batch(channel string, expected uint64, tokens []store.Token, logger *slog.Logger) (*v1.TokenBatch, uint64, bool) {
	batch := &v1.TokenBatch{Tokens: make([]*v1.Token, 0, len(tokens))}
	next := expected
	for i := range tokens {
		token := &tokens[i]
		if token.Offset < next {
			continue
		}
		if token.Offset > next {
			logger.Warn("queue: retained tokens are not contiguous; resuming at the available offset",
				"channel", channel, "expected_offset", next, "actual_offset", token.Offset)
			next = token.Offset
		}
		batch.Tokens = append(batch.Tokens, token_to_proto(token))
		next = increment_offset(token.Offset)
	}
	return batch, next, len(batch.Tokens) > 0
}

// token_to_proto converts a stored token into its protobuf form.
func token_to_proto(token *store.Token) *v1.Token {
	return &v1.Token{
		Offset:         token.Offset,
		Payload:        token.Payload,
		IdempotencyKey: token.IdempotencyKey,
		PublishedAt:    timestamppb.New(token.PublishedAt),
		Metadata:       token.Metadata,
	}
}

// sendHeartbeat sends one idle Heartbeat carrying the channel's current latest
// offset.
func (s *Service) send_heartbeat(
	ctx context.Context,
	channel string,
	stream v1connect.QueueServiceSubscribeServerStream,
) error {
	info, err := s.store.Info(ctx, channel)
	if err != nil {
		return s.stream_error(ctx, "Info", err)
	}
	return send_event(stream, &v1.SubscribeResponse{
		Event: &v1.SubscribeResponse_Heartbeat{Heartbeat: &v1.Heartbeat{
			LatestOffset:     info.LatestOffset,
			ServerTimeUnixMs: time.Now().UnixMilli(),
		}},
	}, "heartbeat")
}

// send_event sends one subscribe response, wrapping transport failures with the
// event kind for local diagnosis. The wrapped error still resolves to its
// Connect code (including context cancellation) for the wire.
func send_event(
	stream v1connect.QueueServiceSubscribeServerStream,
	event *v1.SubscribeResponse,
	kind string,
) error {
	if err := stream.Send(event); err != nil {
		return fmt.Errorf("queue: send %s event: %w", kind, err)
	}
	return nil
}

// streamError maps a store failure during streaming, preferring the context
// error when the stream is being torn down.
func (s *Service) stream_error(ctx context.Context, op string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return s.map_store_error(op, err)
}
