package queue_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	v1 "agent-queue/gen/agentqueue/v1"
	"agent-queue/gen/agentqueue/v1/v1connect"
	"agent-queue/internal/queue"
)

// testStream wraps a Subscribe client stream with assertion helpers. Every
// receive is bounded by the stream context's testTimeout deadline, so a stuck
// server fails the test instead of hanging it.
type testStream struct {
	t      *testing.T
	cancel context.CancelFunc
	stream v1connect.QueueServiceSubscribeClientStream
}

// open_stream starts a subscription and asserts that it can be established.
func open_stream(t *testing.T, client v1connect.QueueServiceClient, req *v1.SubscribeRequest) *testStream {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	stream, err := client.Subscribe(ctx, req)
	if err != nil {
		cancel()
		t.Fatalf("Subscribe(%q): %v (code %v)", req.GetChannel(), err, connect.CodeOf(err))
	}
	result := &testStream{t: t, cancel: cancel, stream: stream}
	t.Cleanup(result.close)
	return result
}

// close releases the stream and cancels its context; it is idempotent.
func (s *testStream) close() {
	_ = s.stream.Close()
	s.cancel()
}

// recv returns the next stream event or fails the test.
func (s *testStream) recv() *v1.SubscribeResponse {
	s.t.Helper()
	msg, err := s.stream.Receive()
	if err != nil {
		s.t.Fatalf("stream receive: %v (code %v)", err, connect.CodeOf(err))
	}
	return msg
}

// recvOpened asserts that the next event is the mandatory SubscribeOpened.
func (s *testStream) recv_opened() *v1.SubscribeOpened {
	s.t.Helper()
	msg := s.recv()
	opened := msg.GetOpened()
	if opened == nil {
		s.t.Fatalf("first stream event = %T, want SubscribeOpened", msg.GetEvent())
	}
	return opened
}

// recvBatch returns the next TokenBatch, skipping idle heartbeats.
func (s *testStream) recv_batch() *v1.TokenBatch {
	s.t.Helper()
	for {
		msg := s.recv()
		switch event := msg.GetEvent().(type) {
		case *v1.SubscribeResponse_Batch:
			return event.Batch
		case *v1.SubscribeResponse_Heartbeat:
			continue
		default:
			s.t.Fatalf("stream event = %T, want TokenBatch", event)
		}
	}
}

// recvCursorExpired asserts that the next event is a CursorExpired.
func (s *testStream) recv_cursor_expired() *v1.CursorExpired {
	s.t.Helper()
	msg := s.recv()
	expired := msg.GetCursorExpired()
	if expired == nil {
		s.t.Fatalf("stream event = %T, want CursorExpired", msg.GetEvent())
	}
	return expired
}

// recvHeartbeat returns the next Heartbeat; a TokenBatch is a failure.
func (s *testStream) recv_heartbeat() *v1.Heartbeat {
	s.t.Helper()
	for {
		msg := s.recv()
		switch event := msg.GetEvent().(type) {
		case *v1.SubscribeResponse_Heartbeat:
			return event.Heartbeat
		case *v1.SubscribeResponse_Batch:
			s.t.Fatalf("received TokenBatch (%v) while waiting for Heartbeat", offsets_of(event.Batch.GetTokens()))
		default:
			s.t.Fatalf("stream event = %T, want Heartbeat", event)
		}
	}
}

// recvBatches reads batches until count tokens have arrived.
func (s *testStream) recv_tokens(count int) []*v1.Token {
	s.t.Helper()
	var tokens []*v1.Token
	for len(tokens) < count {
		batch := s.recv_batch()
		if received := len(tokens) + len(batch.GetTokens()); received > count {
			s.t.Fatalf("received %d tokens, want exactly %d", received, count)
		}
		tokens = append(tokens, batch.GetTokens()...)
	}
	return tokens
}

func TestSubscribeOpenedAndBacklog(t *testing.T) {
	env := new_env(t, queue.Config{})
	for _, payload := range []string{"a", "b", "c"} {
		publish(t, env.client, "backlog", payload)
	}

	stream := open_stream(t, env.client, &v1.SubscribeRequest{
		Channel:    "backlog",
		FromOffset: u64ptr(1),
		MaxBatch:   2,
	})
	opened := stream.recv_opened()
	if opened.GetChannel() != "backlog" {
		t.Fatalf("opened.channel = %q, want backlog", opened.GetChannel())
	}
	if opened.GetConsumerId() != "" {
		t.Fatalf("opened.consumer_id = %q, want empty", opened.GetConsumerId())
	}
	if opened.GetResumeFrom() != 1 || opened.GetEarliestOffset() != 1 || opened.GetLatestOffset() != 3 {
		t.Fatalf("opened = %+v, want resume 1 earliest 1 latest 3", opened)
	}
	if opened.GetAckedOffset() != 0 || opened.GetTruncated() {
		t.Fatalf("opened = %+v, want acked 0, truncated false", opened)
	}
	if opened.GetMaxBatch() != 2 {
		t.Fatalf("opened.max_batch = %d, want 2", opened.GetMaxBatch())
	}
	if opened.GetHeartbeatIntervalMs() != queue.DefaultHeartbeatInterval.Milliseconds() {
		t.Fatalf("opened.heartbeat_interval_ms = %d, want %d",
			opened.GetHeartbeatIntervalMs(), queue.DefaultHeartbeatInterval.Milliseconds())
	}

	first := stream.recv_batch()
	assert_offsets(t, first.GetTokens(), []uint64{1, 2})
	if got := payloads_of(first.GetTokens()); !equal_strings(got, []string{"a", "b"}) {
		t.Fatalf("payloads = %v, want [a b]", got)
	}
	second := stream.recv_batch()
	assert_offsets(t, second.GetTokens(), []uint64{3})
	if got := payloads_of(second.GetTokens()); !equal_strings(got, []string{"c"}) {
		t.Fatalf("payloads = %v, want [c]", got)
	}
}

func TestSubscribeDefaults(t *testing.T) {
	env := new_env(t, queue.Config{})
	stream := open_stream(t, env.client, &v1.SubscribeRequest{Channel: "defaults"})
	opened := stream.recv_opened()
	if opened.GetMaxBatch() != queue.DefaultMaxBatch {
		t.Fatalf("opened.max_batch = %d, want default %d", opened.GetMaxBatch(), queue.DefaultMaxBatch)
	}
	if opened.GetHeartbeatIntervalMs() != queue.DefaultHeartbeatInterval.Milliseconds() {
		t.Fatalf("opened.heartbeat_interval_ms = %d, want default %d",
			opened.GetHeartbeatIntervalMs(), queue.DefaultHeartbeatInterval.Milliseconds())
	}
	if opened.GetResumeFrom() != 1 || opened.GetEarliestOffset() != 0 || opened.GetLatestOffset() != 0 {
		t.Fatalf("opened = %+v, want resume 1 on an empty channel", opened)
	}
}

func TestSubscribeMaxBatchClamp(t *testing.T) {
	env := new_env(t, queue.Config{DefaultMaxBatch: 3, MaxBatch: 5})
	for i := 0; i < 8; i++ {
		publish(t, env.client, "clamped", fmt.Sprintf("t%d", i+1))
	}

	tests := []struct {
		name      string
		maxBatch  uint32
		wantBatch uint32
		wantSizes []int
	}{
		{name: "default", maxBatch: 0, wantBatch: 3, wantSizes: []int{3, 3, 2}},
		{name: "hard cap", maxBatch: 100, wantBatch: 5, wantSizes: []int{5, 3}},
		{name: "explicit one", maxBatch: 1, wantBatch: 1, wantSizes: []int{1, 1, 1, 1, 1, 1, 1, 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stream := open_stream(t, env.client, &v1.SubscribeRequest{
				Channel:    "clamped",
				FromOffset: u64ptr(1),
				MaxBatch:   test.maxBatch,
			})
			opened := stream.recv_opened()
			if opened.GetMaxBatch() != test.wantBatch {
				t.Fatalf("opened.max_batch = %d, want %d", opened.GetMaxBatch(), test.wantBatch)
			}
			var tokens []*v1.Token
			for _, size := range test.wantSizes {
				batch := stream.recv_batch()
				if len(batch.GetTokens()) != size {
					t.Fatalf("batch size = %d, want %d (sizes %v)", len(batch.GetTokens()), size, test.wantSizes)
				}
				tokens = append(tokens, batch.GetTokens()...)
			}
			assert_contiguous(t, tokens, 1)
		})
	}
}

func TestSubscribeFromOffsetAheadOfChannel(t *testing.T) {
	env := new_env(t, queue.Config{})
	publish(t, env.client, "ahead", "a")
	publish(t, env.client, "ahead", "b")

	stream := open_stream(t, env.client, &v1.SubscribeRequest{
		Channel:    "ahead",
		FromOffset: u64ptr(10),
	})
	opened := stream.recv_opened()
	if opened.GetResumeFrom() != 3 {
		t.Fatalf("opened.resume_from = %d, want 3 (clamped to latest+1)", opened.GetResumeFrom())
	}
	if opened.GetLatestOffset() != 2 || opened.GetTruncated() {
		t.Fatalf("opened = %+v, want latest 2 and no truncation", opened)
	}

	publish(t, env.client, "ahead", "c")
	tokens := stream.recv_tokens(1)
	assert_offsets(t, tokens, []uint64{3})
	if got := payloads_of(tokens); !equal_strings(got, []string{"c"}) {
		t.Fatalf("payloads = %v, want [c]", got)
	}
}

func TestSubscribeConsumerAckResume(t *testing.T) {
	env := new_env(t, queue.Config{})
	for i := 0; i < 5; i++ {
		publish(t, env.client, "resume", fmt.Sprintf("t%d", i+1))
	}

	// First session: consume the first four tokens, then disconnect.
	first := open_stream(t, env.client, &v1.SubscribeRequest{
		Channel:    "resume",
		ConsumerId: "worker",
		FromOffset: u64ptr(1),
		MaxBatch:   2,
	})
	opened := first.recv_opened()
	if opened.GetConsumerId() != "worker" || opened.GetAckedOffset() != 0 || opened.GetResumeFrom() != 1 {
		t.Fatalf("opened = %+v, want consumer worker, acked 0, resume 1", opened)
	}
	tokens := first.recv_tokens(4)
	assert_contiguous(t, tokens, 1)
	first.close()

	ack, err := env.client.Ack(unary_ctx(t), &v1.AckRequest{Channel: "resume", ConsumerId: "worker", Offset: 4})
	if err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if ack.GetAckedOffset() != 4 {
		t.Fatalf("acked_offset = %d, want 4", ack.GetAckedOffset())
	}

	// Second session sends only the consumer id: it must resume at 5.
	second := open_stream(t, env.client, &v1.SubscribeRequest{
		Channel:    "resume",
		ConsumerId: "worker",
	})
	opened = second.recv_opened()
	if opened.GetAckedOffset() != 4 {
		t.Fatalf("opened.acked_offset = %d, want 4", opened.GetAckedOffset())
	}
	if opened.GetResumeFrom() != 5 {
		t.Fatalf("opened.resume_from = %d, want 5", opened.GetResumeFrom())
	}
	tokens = second.recv_tokens(1)
	assert_offsets(t, tokens, []uint64{5})
	if got := payloads_of(tokens); !equal_strings(got, []string{"t5"}) {
		t.Fatalf("payloads = %v, want [t5]", got)
	}

	// An explicit from_offset wins over the acknowledged offset, while the
	// acknowledgement is still reported.
	third := open_stream(t, env.client, &v1.SubscribeRequest{
		Channel:    "resume",
		ConsumerId: "worker",
		FromOffset: u64ptr(2),
		MaxBatch:   1,
	})
	opened = third.recv_opened()
	if opened.GetResumeFrom() != 2 {
		t.Fatalf("opened.resume_from = %d, want explicit 2", opened.GetResumeFrom())
	}
	if opened.GetAckedOffset() != 4 {
		t.Fatalf("opened.acked_offset = %d, want 4", opened.GetAckedOffset())
	}
}

func TestSubscribeTruncatedCursor(t *testing.T) {
	env := new_env(t, queue.Config{})
	for i := 0; i < 5; i++ {
		publish(t, env.client, "expiring", fmt.Sprintf("t%d", i+1))
	}
	if _, err := env.client.Trim(unary_ctx(t), &v1.TrimRequest{Channel: "expiring", BeforeOffset: 3}); err != nil {
		t.Fatalf("Trim: %v", err)
	}

	stream := open_stream(t, env.client, &v1.SubscribeRequest{
		Channel:    "expiring",
		FromOffset: u64ptr(1),
	})
	opened := stream.recv_opened()
	if !opened.GetTruncated() {
		t.Fatalf("opened.truncated = false, want true")
	}
	if opened.GetResumeFrom() != 3 || opened.GetEarliestOffset() != 3 || opened.GetLatestOffset() != 5 {
		t.Fatalf("opened = %+v, want resume 3 earliest 3 latest 5", opened)
	}

	expired := stream.recv_cursor_expired()
	if expired.GetRequestedFrom() != 1 || expired.GetEarliestOffset() != 3 || expired.GetSkipped() != 2 {
		t.Fatalf("cursor_expired = %+v, want requested 1 earliest 3 skipped 2", expired)
	}

	tokens := stream.recv_tokens(3)
	assert_contiguous(t, tokens, 3)
	if got := payloads_of(tokens); !equal_strings(got, []string{"t3", "t4", "t5"}) {
		t.Fatalf("payloads = %v, want [t3 t4 t5]", got)
	}
}

func TestSubscribeBeforePublish(t *testing.T) {
	env := new_env(t, queue.Config{})
	stream := open_stream(t, env.client, &v1.SubscribeRequest{Channel: "live"})
	opened := stream.recv_opened()
	if opened.GetChannel() != "live" || opened.GetLatestOffset() != 0 || opened.GetTruncated() {
		t.Fatalf("opened = %+v, want empty live channel", opened)
	}
	if opened.GetResumeFrom() != 1 {
		t.Fatalf("opened.resume_from = %d, want 1", opened.GetResumeFrom())
	}

	// Subscribing auto-created the channel, and a publish after open is
	// delivered without reconnecting.
	publish(t, env.client, "live", "hello")
	tokens := stream.recv_tokens(1)
	assert_offsets(t, tokens, []uint64{1})
	if got := payloads_of(tokens); !equal_strings(got, []string{"hello"}) {
		t.Fatalf("payloads = %v, want [hello]", got)
	}

	publish(t, env.client, "live", "world")
	tokens = stream.recv_tokens(1)
	assert_offsets(t, tokens, []uint64{2})
}

func TestSubscribeHeartbeatWhileIdle(t *testing.T) {
	env := new_env(t, queue.Config{HeartbeatInterval: 20 * time.Millisecond})
	stream := open_stream(t, env.client, &v1.SubscribeRequest{Channel: "heartbeat"})
	opened := stream.recv_opened()
	if opened.GetHeartbeatIntervalMs() != 20 {
		t.Fatalf("opened.heartbeat_interval_ms = %d, want 20", opened.GetHeartbeatIntervalMs())
	}

	before := time.Now()
	first := stream.recv_heartbeat()
	if first.GetLatestOffset() != 0 {
		t.Fatalf("heartbeat.latest_offset = %d, want 0", first.GetLatestOffset())
	}
	if serverTime := time.UnixMilli(first.GetServerTimeUnixMs()); serverTime.Before(before.Add(-time.Minute)) {
		t.Fatalf("heartbeat.server_time_unix_ms = %d, want a current timestamp", first.GetServerTimeUnixMs())
	}

	// Publishing while the stream is idle must wake it and still reset the
	// heartbeat cadence afterwards.
	publish(t, env.client, "heartbeat", "token")
	tokens := stream.recv_tokens(1)
	assert_offsets(t, tokens, []uint64{1})

	second := stream.recv_heartbeat()
	if second.GetLatestOffset() != 1 {
		t.Fatalf("heartbeat.latest_offset = %d, want 1", second.GetLatestOffset())
	}
	// Heartbeats keep flowing while the stream stays idle.
	third := stream.recv_heartbeat()
	if third.GetLatestOffset() != 1 {
		t.Fatalf("heartbeat.latest_offset = %d, want 1", third.GetLatestOffset())
	}
}

func TestSubscribeFromOffsetResumeNoGapsNoDupes(t *testing.T) {
	env := new_env(t, queue.Config{})
	for i := 0; i < 5; i++ {
		publish(t, env.client, "gaps", fmt.Sprintf("t%d", i+1))
	}

	// Consume offsets 1..3, then drop the connection.
	first := open_stream(t, env.client, &v1.SubscribeRequest{
		Channel:    "gaps",
		FromOffset: u64ptr(1),
		MaxBatch:   3,
	})
	opened := first.recv_opened()
	if opened.GetResumeFrom() != 1 {
		t.Fatalf("opened.resume_from = %d, want 1", opened.GetResumeFrom())
	}
	consumed := first.recv_tokens(3)
	assert_contiguous(t, consumed, 1)
	lastSeen := consumed[len(consumed)-1].GetOffset()
	first.close()

	// Publish more while disconnected.
	for i := 5; i < 10; i++ {
		publish(t, env.client, "gaps", fmt.Sprintf("t%d", i+1))
	}

	// Resume after the last received offset and verify the delivery runs on
	// contiguously with no gaps or duplicates.
	second := open_stream(t, env.client, &v1.SubscribeRequest{
		Channel:    "gaps",
		FromOffset: u64ptr(lastSeen + 1),
		MaxBatch:   3,
	})
	opened = second.recv_opened()
	if opened.GetResumeFrom() != lastSeen+1 {
		t.Fatalf("opened.resume_from = %d, want %d", opened.GetResumeFrom(), lastSeen+1)
	}
	remaining := second.recv_tokens(7)
	assert_contiguous(t, remaining, lastSeen+1)
	if got := remaining[len(remaining)-1].GetOffset(); got != 10 {
		t.Fatalf("last delivered offset = %d, want 10", got)
	}
}

func TestSubscribeValidation(t *testing.T) {
	env := new_env(t, queue.Config{})
	tests := []struct {
		name string
		req  *v1.SubscribeRequest
	}{
		{name: "invalid channel", req: &v1.SubscribeRequest{Channel: "bad channel"}},
		{name: "zero from_offset", req: &v1.SubscribeRequest{Channel: "valid-channel", FromOffset: u64ptr(0)}},
		{name: "invalid consumer", req: &v1.SubscribeRequest{Channel: "valid-channel", ConsumerId: "bad consumer"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require_code(t, subscribe_error(t, env.client, test.req), connect.CodeInvalidArgument)
		})
	}
}

// subscribe_error issues a Subscribe and returns the RPC-level error, whether it
// surfaces on the call itself or on the first receive.
func subscribe_error(t *testing.T, client v1connect.QueueServiceClient, req *v1.SubscribeRequest) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := client.Subscribe(ctx, req)
	if err != nil {
		return err
	}
	defer func() { _ = stream.Close() }()
	if _, err := stream.Receive(); err != nil {
		return err
	}
	t.Fatal("expected Subscribe to fail but it opened a stream")
	return nil
}

func TestConcurrentPublishOffsetsContiguous(t *testing.T) {
	env := new_env(t, queue.Config{})

	const producers = 10
	const perProducer = 5
	var waitGroup sync.WaitGroup
	for producer := 0; producer < producers; producer++ {
		waitGroup.Add(1)
		go func(producer int) {
			defer waitGroup.Done()
			for i := 0; i < perProducer; i++ {
				_, err := env.client.Publish(context.Background(), &v1.PublishRequest{
					Channel: "concurrent",
					Token: &v1.TokenInput{
						Payload:        []byte(fmt.Sprintf("p%d-%d", producer, i)),
						IdempotencyKey: fmt.Sprintf("run-%d:%d", producer, i),
					},
				})
				if err != nil {
					t.Errorf("Publish: %v", err)
				}
			}
		}(producer)
	}
	waitGroup.Wait()

	total := producers * perProducer
	stream := open_stream(t, env.client, &v1.SubscribeRequest{
		Channel:    "concurrent",
		FromOffset: u64ptr(1),
	})
	opened := stream.recv_opened()
	if opened.GetLatestOffset() != uint64(total) {
		t.Fatalf("opened.latest_offset = %d, want %d", opened.GetLatestOffset(), total)
	}
	tokens := stream.recv_tokens(total)
	assert_contiguous(t, tokens, 1)

	seen := make(map[string]struct{}, total)
	for _, token := range tokens {
		seen[string(token.GetPayload())] = struct{}{}
	}
	if len(seen) != total {
		t.Fatalf("received %d unique payloads, want %d", len(seen), total)
	}
}

func TestSubscribeReceivesConcurrentPublishes(t *testing.T) {
	env := new_env(t, queue.Config{})
	stream := open_stream(t, env.client, &v1.SubscribeRequest{
		Channel:    "streaming-publish",
		FromOffset: u64ptr(1),
		MaxBatch:   4,
	})
	stream.recv_opened()

	const count = 40
	publishErr := make(chan error, 1)
	go func() {
		for i := 0; i < count; i++ {
			_, err := env.client.Publish(context.Background(), &v1.PublishRequest{
				Channel: "streaming-publish",
				Token:   &v1.TokenInput{Payload: []byte(fmt.Sprintf("t%d", i+1))},
			})
			if err != nil {
				publishErr <- err
				return
			}
		}
		publishErr <- nil
	}()

	tokens := stream.recv_tokens(count)
	assert_contiguous(t, tokens, 1)
	if err := <-publishErr; err != nil {
		t.Fatalf("publishing while subscribed: %v", err)
	}
}

func TestSubscribeAfterChannelEmptiedByTrim(t *testing.T) {
	env := new_env(t, queue.Config{})
	for i := 0; i < 3; i++ {
		publish(t, env.client, "emptied", fmt.Sprintf("t%d", i+1))
	}
	if _, err := env.client.Trim(unary_ctx(t), &v1.TrimRequest{Channel: "emptied", BeforeOffset: 4}); err != nil {
		t.Fatalf("Trim: %v", err)
	}

	// No resume point and no retained tokens: wait for the next offset, which
	// continues after the trimmed history rather than restarting at 1.
	stream := open_stream(t, env.client, &v1.SubscribeRequest{Channel: "emptied"})
	opened := stream.recv_opened()
	if opened.GetEarliestOffset() != 0 || opened.GetLatestOffset() != 3 {
		t.Fatalf("opened = %+v, want empty channel with latest 3", opened)
	}
	if opened.GetResumeFrom() != 4 {
		t.Fatalf("opened.resume_from = %d, want 4", opened.GetResumeFrom())
	}

	publish(t, env.client, "emptied", "t4")
	tokens := stream.recv_tokens(1)
	assert_offsets(t, tokens, []uint64{4})
}

// TestSubscribeTrimmedHistoryTruncation covers resuming at an offset whose
// tokens were trimmed away completely: nothing is retained (EarliestOffset == 0,
// Count == 0) but offsets were assigned (LatestOffset > 0), so the stream must
// restart at latest+1 and report the gap instead of silently lying about the
// resume point.
func TestSubscribeTrimmedHistoryTruncation(t *testing.T) {
	env := new_env(t, queue.Config{})

	t.Run("explicit from_offset", func(t *testing.T) {
		const channel = "history-gone"
		for i := 0; i < 5; i++ {
			publish(t, env.client, channel, fmt.Sprintf("t%d", i+1))
		}
		if _, err := env.client.Trim(unary_ctx(t), &v1.TrimRequest{Channel: channel, BeforeOffset: 6}); err != nil {
			t.Fatalf("Trim: %v", err)
		}
		// The store contract keeps the latest assigned offset even when every
		// token has been trimmed.
		info, err := env.store.Info(unary_ctx(t), channel)
		if err != nil {
			t.Fatalf("store.Info: %v", err)
		}
		if info.Count != 0 || info.EarliestOffset != 0 || info.LatestOffset != 5 {
			t.Fatalf("store info = %+v, want count 0, earliest 0, latest 5", info)
		}

		stream := open_stream(t, env.client, &v1.SubscribeRequest{
			Channel:    channel,
			FromOffset: u64ptr(2),
		})
		opened := stream.recv_opened()
		if !opened.GetTruncated() {
			t.Fatal("opened.truncated = false, want true")
		}
		if opened.GetResumeFrom() != 6 || opened.GetEarliestOffset() != 0 || opened.GetLatestOffset() != 5 {
			t.Fatalf("opened = %+v, want resume 6 earliest 0 latest 5", opened)
		}
		expired := stream.recv_cursor_expired()
		if expired.GetRequestedFrom() != 2 || expired.GetEarliestOffset() != 0 || expired.GetSkipped() != 4 {
			t.Fatalf("cursor_expired = %+v, want requested 2 earliest 0 skipped 4", expired)
		}

		// Delivery continues at the next assigned offset, not at the requested
		// (unavailable) one.
		publish(t, env.client, channel, "t6")
		tokens := stream.recv_tokens(1)
		assert_offsets(t, tokens, []uint64{6})
		if got := payloads_of(tokens); !equal_strings(got, []string{"t6"}) {
			t.Fatalf("payloads = %v, want [t6]", got)
		}
	})

	t.Run("consumer ack resume", func(t *testing.T) {
		const channel = "history-gone-ack"
		for i := 0; i < 5; i++ {
			publish(t, env.client, channel, fmt.Sprintf("t%d", i+1))
		}
		if _, err := env.client.Ack(unary_ctx(t), &v1.AckRequest{Channel: channel, ConsumerId: "worker", Offset: 3}); err != nil {
			t.Fatalf("Ack: %v", err)
		}
		if _, err := env.client.Trim(unary_ctx(t), &v1.TrimRequest{Channel: channel, BeforeOffset: 6}); err != nil {
			t.Fatalf("Trim: %v", err)
		}

		stream := open_stream(t, env.client, &v1.SubscribeRequest{Channel: channel, ConsumerId: "worker"})
		opened := stream.recv_opened()
		if !opened.GetTruncated() {
			t.Fatal("opened.truncated = false, want true")
		}
		if opened.GetAckedOffset() != 3 {
			t.Fatalf("opened.acked_offset = %d, want 3", opened.GetAckedOffset())
		}
		if opened.GetResumeFrom() != 6 || opened.GetEarliestOffset() != 0 || opened.GetLatestOffset() != 5 {
			t.Fatalf("opened = %+v, want resume 6 earliest 0 latest 5", opened)
		}
		// Consumer resume point is acked+1 = 4, so two offsets are unavailable.
		expired := stream.recv_cursor_expired()
		if expired.GetRequestedFrom() != 4 || expired.GetEarliestOffset() != 0 || expired.GetSkipped() != 2 {
			t.Fatalf("cursor_expired = %+v, want requested 4 earliest 0 skipped 2", expired)
		}

		publish(t, env.client, channel, "t6")
		tokens := stream.recv_tokens(1)
		assert_offsets(t, tokens, []uint64{6})
	})

	t.Run("ahead of an emptied channel stays a clamp", func(t *testing.T) {
		const channel = "history-gone-ahead"
		for i := 0; i < 5; i++ {
			publish(t, env.client, channel, fmt.Sprintf("t%d", i+1))
		}
		if _, err := env.client.Trim(unary_ctx(t), &v1.TrimRequest{Channel: channel, BeforeOffset: 6}); err != nil {
			t.Fatalf("Trim: %v", err)
		}

		stream := open_stream(t, env.client, &v1.SubscribeRequest{
			Channel:    channel,
			FromOffset: u64ptr(10),
		})
		opened := stream.recv_opened()
		if opened.GetTruncated() {
			t.Fatalf("opened.truncated = true, want false for a point ahead of the channel")
		}
		if opened.GetResumeFrom() != 6 {
			t.Fatalf("opened.resume_from = %d, want 6 (latest+1)", opened.GetResumeFrom())
		}

		// No CursorExpired event: the first event the client sees is the new
		// token's batch.
		publish(t, env.client, channel, "t6")
		tokens := stream.recv_tokens(1)
		assert_offsets(t, tokens, []uint64{6})
	})
}
