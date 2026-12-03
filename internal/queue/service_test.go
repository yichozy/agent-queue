package queue_test

import (
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "agent-queue/gen/agentqueue/v1"
	"agent-queue/internal/queue"
	"agent-queue/internal/store"
)

func TestPublishOffsetsAndAutoCreate(t *testing.T) {
	env := new_env(t, queue.Config{})

	// Publishing to an unknown channel auto-creates it.
	first := publish(t, env.client, "auto", "hello")
	if first.GetOffset() != 1 || first.GetDuplicate() {
		t.Fatalf("first publish = %+v, want offset 1, duplicate false", first)
	}
	second := publish(t, env.client, "auto", "world")
	if second.GetOffset() != 2 || second.GetDuplicate() {
		t.Fatalf("second publish = %+v, want offset 2, duplicate false", second)
	}

	desc := describe(t, env.client, "auto")
	if desc.GetChannel() != "auto" || desc.GetEarliestOffset() != 1 || desc.GetLatestOffset() != 2 || desc.GetCount() != 2 {
		t.Fatalf("description = %+v, want auto [1..2] count 2", desc)
	}
}

func TestPublishIdempotency(t *testing.T) {
	env := new_env(t, queue.Config{})

	res, err := env.client.Publish(unary_ctx(t), &v1.PublishRequest{
		Channel: "dedupe",
		Token:   &v1.TokenInput{Payload: []byte("first"), IdempotencyKey: "run-1:1"},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if res.GetOffset() != 1 || res.GetDuplicate() {
		t.Fatalf("first publish = %+v, want offset 1, duplicate false", res)
	}

	// Same key, different payload: the original offset comes back.
	dup, err := env.client.Publish(unary_ctx(t), &v1.PublishRequest{
		Channel: "dedupe",
		Token:   &v1.TokenInput{Payload: []byte("ignored"), IdempotencyKey: "run-1:1"},
	})
	if err != nil {
		t.Fatalf("Publish duplicate: %v", err)
	}
	if dup.GetOffset() != 1 || !dup.GetDuplicate() {
		t.Fatalf("duplicate publish = %+v, want offset 1, duplicate true", dup)
	}

	// An empty idempotency key is not deduplicated.
	for i := 0; i < 2; i++ {
		res, err := env.client.Publish(unary_ctx(t), &v1.PublishRequest{
			Channel: "dedupe",
			Token:   &v1.TokenInput{Payload: []byte("no-key")},
		})
		if err != nil {
			t.Fatalf("Publish no-key: %v", err)
		}
		if res.GetDuplicate() {
			t.Fatalf("empty idempotency key was deduplicated: %+v", res)
		}
	}

	desc := describe(t, env.client, "dedupe")
	if desc.GetLatestOffset() != 3 || desc.GetCount() != 3 {
		t.Fatalf("description = %+v, want latest 3 count 3", desc)
	}
}

func TestPublishMetadataAndTimestampRoundTrip(t *testing.T) {
	env := new_env(t, queue.Config{})
	before := timestamppb.Now().AsTime()

	_, err := env.client.Publish(unary_ctx(t), &v1.PublishRequest{
		Channel: "meta",
		Token: &v1.TokenInput{
			Payload: []byte("token"),
			Metadata: map[string]string{
				"model": "test-model",
				"run":   "42",
			},
		},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	stream := open_stream(t, env.client, &v1.SubscribeRequest{
		Channel:    "meta",
		FromOffset: u64ptr(1),
	})
	defer stream.close()
	stream.recv_opened()
	batch := stream.recv_batch()
	if len(batch.GetTokens()) != 1 {
		t.Fatalf("batch has %d tokens, want 1", len(batch.GetTokens()))
	}
	token := batch.GetTokens()[0]
	if string(token.GetPayload()) != "token" {
		t.Fatalf("payload = %q, want %q", token.GetPayload(), "token")
	}
	if got := token.GetMetadata(); got["model"] != "test-model" || got["run"] != "42" {
		t.Fatalf("metadata = %v", got)
	}
	if token.GetPublishedAt() == nil || token.GetPublishedAt().CheckValid() != nil {
		t.Fatalf("published_at = %v, want a valid timestamp", token.GetPublishedAt())
	}
	if published := token.GetPublishedAt().AsTime(); published.Before(before.Add(-time.Minute)) {
		t.Fatalf("published_at = %v, want close to %v", published, before)
	}
}

func TestPublishEmptyPayloadAllowed(t *testing.T) {
	env := new_env(t, queue.Config{})
	res, err := env.client.Publish(unary_ctx(t), &v1.PublishRequest{
		Channel: "empty-payload",
		Token:   &v1.TokenInput{},
	})
	if err != nil {
		t.Fatalf("Publish(empty payload): %v", err)
	}
	if res.GetOffset() != 1 {
		t.Fatalf("offset = %d, want 1", res.GetOffset())
	}

	stream := open_stream(t, env.client, &v1.SubscribeRequest{Channel: "empty-payload"})
	defer stream.close()
	stream.recv_opened()
	token := stream.recv_batch().GetTokens()[0]
	if len(token.GetPayload()) != 0 {
		t.Fatalf("payload = %q, want empty", token.GetPayload())
	}
}

func TestPublishValidation(t *testing.T) {
	cfg := queue.Config{MaxPayloadBytes: 4}
	env := new_env(t, cfg)

	bigMetadata := map[string]string{}
	for i := 0; i < 33; i++ {
		bigMetadata[string(rune('a'+i))] = "v"
	}

	tests := []struct {
		name string
		req  *v1.PublishRequest
	}{
		{
			name: "empty channel",
			req:  &v1.PublishRequest{Token: input("ok")},
		},
		{
			name: "invalid channel",
			req:  &v1.PublishRequest{Channel: "bad channel", Token: input("ok")},
		},
		{
			name: "channel starts with separator",
			req:  &v1.PublishRequest{Channel: "-leading", Token: input("ok")},
		},
		{
			name: "nil token",
			req:  &v1.PublishRequest{Channel: "valid-channel"},
		},
		{
			name: "payload too large",
			req:  &v1.PublishRequest{Channel: "valid-channel", Token: input("12345")},
		},
		{
			name: "idempotency key too large",
			req: &v1.PublishRequest{Channel: "valid-channel", Token: &v1.TokenInput{
				IdempotencyKey: strings.Repeat("k", 257),
			}},
		},
		{
			name: "too many metadata entries",
			req:  &v1.PublishRequest{Channel: "valid-channel", Token: &v1.TokenInput{Metadata: bigMetadata}},
		},
		{
			name: "metadata key too large",
			req: &v1.PublishRequest{Channel: "valid-channel", Token: &v1.TokenInput{
				Metadata: map[string]string{strings.Repeat("k", 1025): "v"},
			}},
		},
		{
			name: "metadata value too large",
			req: &v1.PublishRequest{Channel: "valid-channel", Token: &v1.TokenInput{
				Metadata: map[string]string{"k": strings.Repeat("v", 1025)},
			}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := env.client.Publish(unary_ctx(t), test.req)
			require_code(t, err, connect.CodeInvalidArgument)
		})
	}

	// The limits are inclusive: exactly at the maximum is accepted.
	_, err := env.client.Publish(unary_ctx(t), &v1.PublishRequest{
		Channel: "valid-channel",
		Token: &v1.TokenInput{
			Payload:        []byte("1234"),
			IdempotencyKey: strings.Repeat("k", 256),
			Metadata:       map[string]string{strings.Repeat("k", 1024): strings.Repeat("v", 1024)},
		},
	})
	if err != nil {
		t.Fatalf("publish at the size limits: %v", err)
	}
}

func TestPublishBatchOffsetsAndDuplicates(t *testing.T) {
	env := new_env(t, queue.Config{MaxBatchTokens: 10})

	res := publish_inputs(t, env.client, "batch", input("a"), input("b"), input("c"))
	if want := []uint64{1, 2, 3}; !equal_uint64s(res.GetOffsets(), want) {
		t.Fatalf("offsets = %v, want %v", res.GetOffsets(), want)
	}
	if res.GetDuplicateCount() != 0 {
		t.Fatalf("duplicate_count = %d, want 0", res.GetDuplicateCount())
	}

	// A key repeated inside one batch maps to the first occurrence's offset.
	res = publish_inputs(t, env.client, "batch", input_with_key("k1"), input_with_key("k2"), input_with_key("k1"))
	if want := []uint64{4, 5, 4}; !equal_uint64s(res.GetOffsets(), want) {
		t.Fatalf("offsets = %v, want %v", res.GetOffsets(), want)
	}
	if res.GetDuplicateCount() != 1 {
		t.Fatalf("duplicate_count = %d, want 1", res.GetDuplicateCount())
	}

	// A retried batch deduplicates against earlier batches.
	res = publish_inputs(t, env.client, "batch", input_with_key("k1"), input_with_key("k3"))
	if want := []uint64{4, 6}; !equal_uint64s(res.GetOffsets(), want) {
		t.Fatalf("offsets = %v, want %v", res.GetOffsets(), want)
	}
	if res.GetDuplicateCount() != 1 {
		t.Fatalf("duplicate_count = %d, want 1", res.GetDuplicateCount())
	}

	desc := describe(t, env.client, "batch")
	if desc.GetLatestOffset() != 6 || desc.GetCount() != 6 {
		t.Fatalf("description = %+v, want latest 6 count 6", desc)
	}
}

func TestPublishBatchValidation(t *testing.T) {
	cfg := queue.Config{MaxBatchTokens: 2, MaxPayloadBytes: 4}
	env := new_env(t, cfg)

	tests := []struct {
		name string
		req  *v1.PublishBatchRequest
	}{
		{
			name: "invalid channel",
			req:  &v1.PublishBatchRequest{Channel: "!!", Tokens: []*v1.TokenInput{input("ok")}},
		},
		{
			name: "empty batch",
			req:  &v1.PublishBatchRequest{Channel: "valid-channel"},
		},
		{
			name: "batch too large",
			req: &v1.PublishBatchRequest{Channel: "valid-channel", Tokens: []*v1.TokenInput{
				input("a"), input("b"), input("c"),
			}},
		},
		{
			name: "oversized payload in batch",
			req:  &v1.PublishBatchRequest{Channel: "valid-channel", Tokens: []*v1.TokenInput{input("12345")}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := env.client.PublishBatch(unary_ctx(t), test.req)
			require_code(t, err, connect.CodeInvalidArgument)
		})
	}

	// Exactly MaxBatchTokens inputs are accepted, and the batch auto-creates
	// its channel.
	res := publish_inputs(t, env.client, "batch-limit", input("a"), input("b"))
	if want := []uint64{1, 2}; !equal_uint64s(res.GetOffsets(), want) {
		t.Fatalf("offsets = %v, want %v", res.GetOffsets(), want)
	}
}

func TestPublishBatchDefaultLimit(t *testing.T) {
	env := new_env(t, queue.Config{})
	inputs := make([]*v1.TokenInput, queue.DefaultMaxBatchTokens+1)
	for i := range inputs {
		inputs[i] = &v1.TokenInput{}
	}
	_, err := env.client.PublishBatch(unary_ctx(t), &v1.PublishBatchRequest{Channel: "too-many", Tokens: inputs})
	require_code(t, err, connect.CodeInvalidArgument)
}

func TestAckMonotonic(t *testing.T) {
	env := new_env(t, queue.Config{})
	publish(t, env.client, "acks", "a")
	publish(t, env.client, "acks", "b")
	publish(t, env.client, "acks", "c")

	for _, test := range []struct {
		request  uint64
		wantAck  uint64
		reported bool
	}{
		{request: 3, wantAck: 3},
		{request: 2, wantAck: 3}, // never moves backwards
		{request: 5, wantAck: 5}, // ahead of the channel is allowed
	} {
		res, err := env.client.Ack(unary_ctx(t), &v1.AckRequest{Channel: "acks", ConsumerId: "consumer-1", Offset: test.request})
		if err != nil {
			t.Fatalf("Ack(%d): %v", test.request, err)
		}
		if res.GetAckedOffset() != test.wantAck {
			t.Fatalf("Ack(%d) = %d, want %d", test.request, res.GetAckedOffset(), test.wantAck)
		}
	}

	acked, ok, err := env.store.AckedOffset(unary_ctx(t), "acks", "consumer-1")
	if err != nil {
		t.Fatalf("AckedOffset: %v", err)
	}
	if !ok || acked != 5 {
		t.Fatalf("AckedOffset = (%d, %v), want (5, true)", acked, ok)
	}
}

func TestAckValidation(t *testing.T) {
	env := new_env(t, queue.Config{})

	tests := []struct {
		name string
		req  *v1.AckRequest
		want connect.Code
	}{
		{
			name: "invalid channel",
			req:  &v1.AckRequest{Channel: "bad channel", ConsumerId: "consumer-1", Offset: 1},
			want: connect.CodeInvalidArgument,
		},
		{
			name: "empty consumer",
			req:  &v1.AckRequest{Channel: "acks", Offset: 1},
			want: connect.CodeInvalidArgument,
		},
		{
			name: "invalid consumer",
			req:  &v1.AckRequest{Channel: "acks", ConsumerId: "bad consumer", Offset: 1},
			want: connect.CodeInvalidArgument,
		},
		{
			name: "zero offset",
			req:  &v1.AckRequest{Channel: "acks", ConsumerId: "consumer-1"},
			want: connect.CodeInvalidArgument,
		},
		{
			name: "unknown channel",
			req:  &v1.AckRequest{Channel: "never-created", ConsumerId: "consumer-1", Offset: 1},
			want: connect.CodeNotFound,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := env.client.Ack(unary_ctx(t), test.req)
			require_code(t, err, test.want)
		})
	}
}

func TestCreateDescribeChannel(t *testing.T) {
	env := new_env(t, queue.Config{})

	res, err := env.client.CreateChannel(unary_ctx(t), &v1.CreateChannelRequest{
		Channel: "created",
		Config:  &v1.ChannelConfig{MaxMessages: 10, TtlSeconds: 60},
	})
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	created := res.GetChannel()
	if created == nil {
		t.Fatal("CreateChannel returned a nil description")
	}
	if created.GetChannel() != "created" {
		t.Fatalf("channel = %q, want created", created.GetChannel())
	}
	if created.GetEarliestOffset() != 0 || created.GetLatestOffset() != 0 || created.GetCount() != 0 {
		t.Fatalf("description = %+v, want an empty channel", created)
	}
	if created.GetConfig().GetMaxMessages() != 10 || created.GetConfig().GetTtlSeconds() != 60 {
		t.Fatalf("config = %+v, want max_messages 10 ttl 60", created.GetConfig())
	}
	if created.GetCreatedAt() == nil || created.GetCreatedAt().CheckValid() != nil {
		t.Fatalf("created_at = %v, want a valid timestamp", created.GetCreatedAt())
	}
	if createdAt := created.GetCreatedAt().AsTime(); createdAt.IsZero() {
		t.Fatal("created_at is the zero time")
	}

	// Describe returns the same snapshot.
	described := describe(t, env.client, "created")
	if described.GetConfig().GetMaxMessages() != 10 || described.GetConfig().GetTtlSeconds() != 60 {
		t.Fatalf("described config = %+v", described.GetConfig())
	}
	if !described.GetCreatedAt().AsTime().Equal(created.GetCreatedAt().AsTime()) {
		t.Fatalf("describe created_at = %v, want %v", described.GetCreatedAt().AsTime(), created.GetCreatedAt().AsTime())
	}

	// Re-creating the same channel conflicts.
	_, err = env.client.CreateChannel(unary_ctx(t), &v1.CreateChannelRequest{Channel: "created"})
	require_code(t, err, connect.CodeAlreadyExists)
}

func TestCreateChannelDefaultsAndValidation(t *testing.T) {
	env := new_env(t, queue.Config{
		DefaultChannelConfig: store.ChannelConfig{MaxMessages: 7, TTL: 90 * time.Second},
	})

	// Absent config uses the server defaults.
	res, err := env.client.CreateChannel(unary_ctx(t), &v1.CreateChannelRequest{Channel: "defaults"})
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	if res.GetChannel().GetConfig().GetMaxMessages() != 7 || res.GetChannel().GetConfig().GetTtlSeconds() != 90 {
		t.Fatalf("config = %+v, want server defaults 7/90", res.GetChannel().GetConfig())
	}

	tests := []struct {
		name   string
		req    *v1.CreateChannelRequest
		want   connect.Code
		detail string
	}{
		{
			name: "invalid channel",
			req:  &v1.CreateChannelRequest{Channel: "bad channel"},
			want: connect.CodeInvalidArgument,
		},
		{
			name: "max_messages too large",
			req: &v1.CreateChannelRequest{Channel: "bad-config-1", Config: &v1.ChannelConfig{
				MaxMessages: 1_000_001,
			}},
			want: connect.CodeInvalidArgument,
		},
		{
			name: "ttl negative",
			req: &v1.CreateChannelRequest{Channel: "bad-config-2", Config: &v1.ChannelConfig{
				TtlSeconds: -1,
			}},
			want: connect.CodeInvalidArgument,
		},
		{
			name: "ttl too large",
			req: &v1.CreateChannelRequest{Channel: "bad-config-3", Config: &v1.ChannelConfig{
				TtlSeconds: 86_401,
			}},
			want: connect.CodeInvalidArgument,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := env.client.CreateChannel(unary_ctx(t), test.req)
			require_code(t, err, test.want)
		})
	}

	// Boundary values are accepted.
	for _, config := range []*v1.ChannelConfig{
		{MaxMessages: 1_000_000, TtlSeconds: 86_400},
		{MaxMessages: 0, TtlSeconds: 0},
	} {
		channel := "boundary-" + strings.Repeat("x", int(config.GetMaxMessages()%3))
		_, err := env.client.CreateChannel(unary_ctx(t), &v1.CreateChannelRequest{Channel: channel, Config: config})
		if err != nil {
			t.Fatalf("CreateChannel(%+v): %v", config, err)
		}
	}
}

func TestDescribeChannelValidationAndNotFound(t *testing.T) {
	env := new_env(t, queue.Config{})

	_, err := env.client.DescribeChannel(unary_ctx(t), &v1.DescribeChannelRequest{Channel: "bad channel"})
	require_code(t, err, connect.CodeInvalidArgument)

	_, err = env.client.DescribeChannel(unary_ctx(t), &v1.DescribeChannelRequest{Channel: "never-created"})
	require_code(t, err, connect.CodeNotFound)
}

func TestListChannels(t *testing.T) {
	env := new_env(t, queue.Config{})

	publish(t, env.client, "aaa", "1")
	publish(t, env.client, "aaa", "2")
	if _, err := env.client.CreateChannel(unary_ctx(t), &v1.CreateChannelRequest{Channel: "ccc"}); err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	publish(t, env.client, "bbb", "1")

	res, err := env.client.ListChannels(unary_ctx(t), &v1.ListChannelsRequest{})
	if err != nil {
		t.Fatalf("ListChannels: %v", err)
	}
	names := make([]string, len(res.GetChannels()))
	for i, channel := range res.GetChannels() {
		names[i] = channel.GetChannel()
	}
	if want := []string{"aaa", "bbb", "ccc"}; !equal_strings(names, want) {
		t.Fatalf("channels = %v, want %v", names, want)
	}
	if res.GetChannels()[0].GetLatestOffset() != 2 || res.GetChannels()[0].GetCount() != 2 {
		t.Fatalf("aaa description = %+v, want latest 2 count 2", res.GetChannels()[0])
	}
	if res.GetChannels()[2].GetCreatedAt() == nil || res.GetChannels()[2].GetCreatedAt().CheckValid() != nil {
		t.Fatalf("ccc created_at = %v", res.GetChannels()[2].GetCreatedAt())
	}
}

func TestTrim(t *testing.T) {
	env := new_env(t, queue.Config{})
	for i := 0; i < 5; i++ {
		publish(t, env.client, "trimmed", string(rune('a'+i)))
	}

	res, err := env.client.Trim(unary_ctx(t), &v1.TrimRequest{Channel: "trimmed", BeforeOffset: 4})
	if err != nil {
		t.Fatalf("Trim: %v", err)
	}
	if res.GetEarliestOffset() != 4 || res.GetTrimmed() != 3 {
		t.Fatalf("Trim = %+v, want earliest 4 trimmed 3", res)
	}
	desc := describe(t, env.client, "trimmed")
	if desc.GetEarliestOffset() != 4 || desc.GetLatestOffset() != 5 || desc.GetCount() != 2 {
		t.Fatalf("description = %+v, want [4..5] count 2", desc)
	}

	// Trimming everything keeps the latest offset but empties the channel.
	res, err = env.client.Trim(unary_ctx(t), &v1.TrimRequest{Channel: "trimmed", BeforeOffset: 100})
	if err != nil {
		t.Fatalf("Trim: %v", err)
	}
	if res.GetEarliestOffset() != 0 || res.GetTrimmed() != 2 {
		t.Fatalf("Trim = %+v, want earliest 0 trimmed 2", res)
	}
	desc = describe(t, env.client, "trimmed")
	if desc.GetEarliestOffset() != 0 || desc.GetLatestOffset() != 5 || desc.GetCount() != 0 {
		t.Fatalf("description = %+v, want empty with latest 5", desc)
	}

	_, err = env.client.Trim(unary_ctx(t), &v1.TrimRequest{Channel: "never-created", BeforeOffset: 1})
	require_code(t, err, connect.CodeNotFound)

	_, err = env.client.Trim(unary_ctx(t), &v1.TrimRequest{Channel: "bad channel", BeforeOffset: 1})
	require_code(t, err, connect.CodeInvalidArgument)
}

func equal_uint64s(got, want []uint64) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func equal_strings(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestCreateChannelRetentionApplied(t *testing.T) {
	env := new_env(t, queue.Config{})
	_, err := env.client.CreateChannel(unary_ctx(t), &v1.CreateChannelRequest{
		Channel: "retained",
		Config:  &v1.ChannelConfig{MaxMessages: 3},
	})
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	for i := 0; i < 5; i++ {
		publish(t, env.client, "retained", string(rune('a'+i)))
	}
	desc := describe(t, env.client, "retained")
	if desc.GetEarliestOffset() != 3 || desc.GetLatestOffset() != 5 || desc.GetCount() != 3 {
		t.Fatalf("description = %+v, want [3..5] count 3", desc)
	}
}

func TestStoreClosedMapsToUnavailable(t *testing.T) {
	env := new_env(t, queue.Config{})
	publish(t, env.client, "closed", "before-close")
	if err := env.store.Close(); err != nil {
		t.Fatalf("closing store: %v", err)
	}

	_, err := env.client.Publish(unary_ctx(t), &v1.PublishRequest{Channel: "closed", Token: input("x")})
	require_code(t, err, connect.CodeUnavailable)

	_, err = env.client.DescribeChannel(unary_ctx(t), &v1.DescribeChannelRequest{Channel: "closed"})
	require_code(t, err, connect.CodeUnavailable)

	_, err = env.client.Ack(unary_ctx(t), &v1.AckRequest{Channel: "closed", ConsumerId: "c", Offset: 1})
	require_code(t, err, connect.CodeUnavailable)

	require_code(t, subscribe_error(t, env.client, &v1.SubscribeRequest{Channel: "closed"}), connect.CodeUnavailable)
}

func TestClearChannel(t *testing.T) {
	env := new_env(t, queue.Config{})
	for i := 0; i < 4; i++ {
		publish(t, env.client, "clearable", string(rune('a'+i)))
	}
	if _, err := env.client.Ack(unary_ctx(t), &v1.AckRequest{
		Channel:    "clearable",
		ConsumerId: "consumer-1",
		Offset:     3,
	}); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	res, err := env.client.ClearChannel(unary_ctx(t), &v1.ClearChannelRequest{Channel: "clearable"})
	if err != nil {
		t.Fatalf("ClearChannel: %v", err)
	}
	if res.GetCleared() != 4 || res.GetEarliestOffset() != 0 || res.GetLatestOffset() != 4 {
		t.Fatalf("ClearChannel = %+v, want cleared 4 earliest 0 latest 4", res)
	}

	desc := describe(t, env.client, "clearable")
	if desc.GetEarliestOffset() != 0 || desc.GetLatestOffset() != 4 || desc.GetCount() != 0 || desc.GetConsumerCount() != 0 {
		t.Fatalf("description after clear = %+v, want empty with latest 4", desc)
	}

	// The next publish continues from latest+1.
	next := publish(t, env.client, "clearable", "after")
	if next.GetOffset() != 5 {
		t.Fatalf("publish after clear offset = %d, want 5", next.GetOffset())
	}

	// Acknowledgement state was cleared: a new consumer-only subscription
	// starts from the channel's next offset instead of a stale ack.
	stream, err := env.client.Subscribe(unary_ctx(t), &v1.SubscribeRequest{
		Channel:    "clearable",
		ConsumerId: "consumer-1",
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer stream.Close()
	opened, err := stream.Receive()
	if err != nil {
		t.Fatalf("Receive opened: %v", err)
	}
	if info := opened.GetOpened(); info == nil || info.GetAckedOffset() != 0 || info.GetResumeFrom() != 5 {
		t.Fatalf("opened after clear = %+v, want acked 0 resume_from 5", opened.GetOpened())
	}

	// Clearing a channel that never existed is NotFound; invalid names are
	// rejected before hitting the store.
	_, err = env.client.ClearChannel(unary_ctx(t), &v1.ClearChannelRequest{Channel: "never-created"})
	require_code(t, err, connect.CodeNotFound)
	_, err = env.client.ClearChannel(unary_ctx(t), &v1.ClearChannelRequest{Channel: "bad channel"})
	require_code(t, err, connect.CodeInvalidArgument)
}

func TestResetChannel(t *testing.T) {
	env := new_env(t, queue.Config{})
	for i := 0; i < 3; i++ {
		publish(t, env.client, "resettable", string(rune('a'+i)))
	}
	if _, err := env.client.Ack(unary_ctx(t), &v1.AckRequest{
		Channel:    "resettable",
		ConsumerId: "consumer-1",
		Offset:     2,
	}); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	res, err := env.client.ResetChannel(unary_ctx(t), &v1.ResetChannelRequest{Channel: "resettable"})
	if err != nil {
		t.Fatalf("ResetChannel: %v", err)
	}
	channel := res.GetChannel()
	if channel.GetEarliestOffset() != 0 || channel.GetLatestOffset() != 0 ||
		channel.GetCount() != 0 || channel.GetConsumerCount() != 0 {
		t.Fatalf("reset channel = %+v, want empty with latest 0", channel)
	}

	// Offsets restart at 1.
	first := publish(t, env.client, "resettable", "fresh")
	if first.GetOffset() != 1 {
		t.Fatalf("publish after reset offset = %d, want 1", first.GetOffset())
	}

	// A supplied policy replaces the old one; an omitted policy keeps it.
	res, err = env.client.ResetChannel(unary_ctx(t), &v1.ResetChannelRequest{
		Channel: "resettable",
		Config:  &v1.ChannelConfig{MaxMessages: 5, TtlSeconds: 120},
	})
	if err != nil {
		t.Fatalf("ResetChannel with config: %v", err)
	}
	if cfg := res.GetChannel().GetConfig(); cfg.GetMaxMessages() != 5 || cfg.GetTtlSeconds() != 120 {
		t.Fatalf("config after reset = %+v, want max 5 ttl 120", cfg)
	}
	res, err = env.client.ResetChannel(unary_ctx(t), &v1.ResetChannelRequest{Channel: "resettable"})
	if err != nil {
		t.Fatalf("ResetChannel keep config: %v", err)
	}
	if cfg := res.GetChannel().GetConfig(); cfg.GetMaxMessages() != 5 || cfg.GetTtlSeconds() != 120 {
		t.Fatalf("config was not preserved: %+v", cfg)
	}

	_, err = env.client.ResetChannel(unary_ctx(t), &v1.ResetChannelRequest{Channel: "never-created"})
	require_code(t, err, connect.CodeNotFound)
	_, err = env.client.ResetChannel(unary_ctx(t), &v1.ResetChannelRequest{Channel: "bad channel"})
	require_code(t, err, connect.CodeInvalidArgument)
	_, err = env.client.ResetChannel(unary_ctx(t), &v1.ResetChannelRequest{
		Channel: "resettable",
		Config:  &v1.ChannelConfig{MaxMessages: 1_000_001},
	})
	require_code(t, err, connect.CodeInvalidArgument)
	_, err = env.client.ResetChannel(unary_ctx(t), &v1.ResetChannelRequest{
		Channel: "resettable",
		Config:  &v1.ChannelConfig{TtlSeconds: -1},
	})
	require_code(t, err, connect.CodeInvalidArgument)
}
