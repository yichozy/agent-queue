// Package queue implements the agentqueue.v1.QueueService ConnectRPC handlers on
// top of the store.Store contract.
//
// The service translates protobuf requests into store operations, enforces the
// server's configured limits (payload size, batch sizes, retention bounds), and
// maps store errors to Connect status codes. Subscribe is implemented in
// subscribe.go; the unary RPCs live here.
package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "agent-queue/gen/agentqueue/v1"
	"agent-queue/gen/agentqueue/v1/v1connect"
	"agent-queue/internal/store"
)

// Defaults applied by New when the corresponding Config field is zero.
const (
	DefaultHeartbeatInterval = 15 * time.Second
	DefaultMaxBatch          = 32
	DefaultMaxBatchCap       = 256
	DefaultMaxPayloadBytes   = 64 << 10 // 64 KiB
	DefaultMaxBatchTokens    = 1000
)

// Validation limits that are part of the wire contract rather than the server
// configuration.
const (
	maxIdempotencyKeyBytes = 256
	maxMetadataEntries     = 32
	maxMetadataFieldBytes  = 1024
	maxChannelMaxMessages  = 1_000_000
	maxChannelTTLSeconds   = 86_400
)

// Config is the tunable server configuration for a Service. Zero values select
// the package defaults (see the Default* constants).
type Config struct {
	// DefaultChannelConfig is the retention policy used when Subscribe
	// auto-creates a channel. Publish auto-creation instead uses the store's
	// own default policy (store.Store.Append semantics).
	DefaultChannelConfig store.ChannelConfig
	// HeartbeatInterval is how long a subscription may be idle before the
	// server sends a Heartbeat event. Defaults to 15s.
	HeartbeatInterval time.Duration
	// DefaultMaxBatch is the number of tokens per TokenBatch frame when a
	// Subscribe request does not ask for a specific size. Defaults to 32.
	DefaultMaxBatch uint32
	// MaxBatch is the hard upper bound on tokens per TokenBatch frame, applied
	// to both requested and default batch sizes. Defaults to 256.
	MaxBatch uint32
	// MaxPayloadBytes is the largest accepted token payload, in bytes.
	// Defaults to 64 KiB.
	MaxPayloadBytes int
	// MaxBatchTokens is the largest accepted number of inputs in one
	// PublishBatch request. Defaults to 1000.
	MaxBatchTokens int
}

// Service implements v1connect.QueueServiceHandler.
type Service struct {
	store  store.Store
	cfg    Config
	logger *slog.Logger
}

var _ v1connect.QueueServiceHandler = (*Service)(nil)

// New creates a QueueService handler backed by st. Nil logger values are
// replaced with a discarded logger.
func New(st store.Store, cfg Config, logger *slog.Logger) *Service {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Service{
		store:  st,
		cfg:    normalize_config(cfg),
		logger: logger,
	}
}

// normalize_config fills in zero values with the package defaults.
func normalize_config(cfg Config) Config {
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if cfg.MaxBatch == 0 {
		cfg.MaxBatch = DefaultMaxBatchCap
	}
	if cfg.DefaultMaxBatch == 0 {
		cfg.DefaultMaxBatch = DefaultMaxBatch
	}
	if cfg.MaxPayloadBytes <= 0 {
		cfg.MaxPayloadBytes = DefaultMaxPayloadBytes
	}
	if cfg.MaxBatchTokens <= 0 {
		cfg.MaxBatchTokens = DefaultMaxBatchTokens
	}
	return cfg
}

// effectiveMaxBatch resolves a Subscribe request's max_batch into the batch size
// actually used for the stream, within [1, cfg.MaxBatch].
func (s *Service) effective_max_batch(requested uint32) uint32 {
	batch := requested
	if batch == 0 {
		batch = s.cfg.DefaultMaxBatch
	}
	if batch > s.cfg.MaxBatch {
		batch = s.cfg.MaxBatch
	}
	if batch == 0 {
		// normalize_config guarantees cfg.MaxBatch >= 1; this only protects
		// against a Service constructed without New.
		batch = 1
	}
	return batch
}

// Publish appends a single token to a channel, creating the channel with the
// store's default policy when it does not exist.
func (s *Service) Publish(ctx context.Context, req *v1.PublishRequest) (*v1.PublishResponse, error) {
	channel := req.GetChannel()
	if err := store.ValidateChannelName(channel); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	token := req.GetToken()
	if token == nil {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "token is required")
	}
	if err := s.validate_token_input("token", token); err != nil {
		return nil, err
	}
	results, err := s.store.Append(ctx, channel, []store.TokenInput{to_store_token_input(token)})
	if err != nil {
		return nil, s.map_store_error("Append", err)
	}
	if len(results) != 1 {
		return nil, s.internal_error("Append", fmt.Errorf("store returned %d results for 1 input", len(results)))
	}
	return &v1.PublishResponse{
		Offset:    results[0].Offset,
		Duplicate: results[0].Duplicate,
	}, nil
}

// PublishBatch appends several tokens to a channel atomically.
func (s *Service) PublishBatch(ctx context.Context, req *v1.PublishBatchRequest) (*v1.PublishBatchResponse, error) {
	channel := req.GetChannel()
	if err := store.ValidateChannelName(channel); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	inputs := req.GetTokens()
	if len(inputs) == 0 {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "batch must contain at least one token")
	}
	if len(inputs) > s.cfg.MaxBatchTokens {
		return nil, connect.Errorf(connect.CodeInvalidArgument,
			"batch contains %d tokens, exceeds the maximum of %d", len(inputs), s.cfg.MaxBatchTokens)
	}
	storeInputs := make([]store.TokenInput, len(inputs))
	for i, input := range inputs {
		if err := s.validate_token_input(fmt.Sprintf("token %d", i), input); err != nil {
			return nil, err
		}
		storeInputs[i] = to_store_token_input(input)
	}
	results, err := s.store.Append(ctx, channel, storeInputs)
	if err != nil {
		return nil, s.map_store_error("Append", err)
	}
	if len(results) != len(inputs) {
		return nil, s.internal_error("Append", fmt.Errorf("store returned %d results for %d inputs", len(results), len(inputs)))
	}
	offsets := make([]uint64, len(results))
	duplicates := uint32(0)
	for i, result := range results {
		offsets[i] = result.Offset
		if result.Duplicate {
			duplicates++
		}
	}
	return &v1.PublishBatchResponse{
		Offsets:        offsets,
		DuplicateCount: duplicates,
	}, nil
}

// Ack records the highest processed offset for a consumer.
func (s *Service) Ack(ctx context.Context, req *v1.AckRequest) (*v1.AckResponse, error) {
	channel := req.GetChannel()
	if err := store.ValidateChannelName(channel); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	if err := store.ValidateConsumerID(req.GetConsumerId()); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	if req.GetOffset() == 0 {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "offset must be greater than zero")
	}
	acked, err := s.store.Ack(ctx, channel, req.GetConsumerId(), req.GetOffset())
	if err != nil {
		return nil, s.map_store_error("Ack", err)
	}
	return &v1.AckResponse{AckedOffset: acked}, nil
}

// CreateChannel creates a channel with an explicit retention policy.
func (s *Service) CreateChannel(ctx context.Context, req *v1.CreateChannelRequest) (*v1.CreateChannelResponse, error) {
	channel := req.GetChannel()
	if err := store.ValidateChannelName(channel); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	cfg, err := s.channel_config(req.GetConfig())
	if err != nil {
		return nil, err
	}
	info, err := s.store.CreateChannel(ctx, channel, cfg)
	if err != nil {
		return nil, s.map_store_error("CreateChannel", err)
	}
	return &v1.CreateChannelResponse{Channel: channel_description(info)}, nil
}

// channelConfig validates a wire retention policy and converts it to a store
// config. A nil requested policy yields the server's default policy.
func (s *Service) channel_config(requested *v1.ChannelConfig) (store.ChannelConfig, error) {
	cfg := s.cfg.DefaultChannelConfig
	if requested == nil {
		return cfg, nil
	}
	if requested.GetMaxMessages() > maxChannelMaxMessages {
		return store.ChannelConfig{}, connect.Errorf(connect.CodeInvalidArgument,
			"max_messages %d exceeds the maximum of %d", requested.GetMaxMessages(), maxChannelMaxMessages)
	}
	ttlSeconds := requested.GetTtlSeconds()
	if ttlSeconds < 0 || ttlSeconds > maxChannelTTLSeconds {
		return store.ChannelConfig{}, connect.Errorf(connect.CodeInvalidArgument,
			"ttl_seconds %d must be between 0 and %d", ttlSeconds, maxChannelTTLSeconds)
	}
	return store.ChannelConfig{
		MaxMessages: int(requested.GetMaxMessages()),
		TTL:         time.Duration(ttlSeconds) * time.Second,
	}, nil
}

// DescribeChannel returns offsets and retention configuration for a channel.
func (s *Service) DescribeChannel(ctx context.Context, req *v1.DescribeChannelRequest) (*v1.DescribeChannelResponse, error) {
	channel := req.GetChannel()
	if err := store.ValidateChannelName(channel); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	info, err := s.store.Info(ctx, channel)
	if err != nil {
		return nil, s.map_store_error("Info", err)
	}
	return &v1.DescribeChannelResponse{Channel: channel_description(info)}, nil
}

// ListChannels lists all live channels.
func (s *Service) ListChannels(ctx context.Context, _ *v1.ListChannelsRequest) (*v1.ListChannelsResponse, error) {
	infos, err := s.store.List(ctx)
	if err != nil {
		return nil, s.map_store_error("List", err)
	}
	channels := make([]*v1.ChannelDescription, len(infos))
	for i, info := range infos {
		channels[i] = channel_description(info)
	}
	return &v1.ListChannelsResponse{Channels: channels}, nil
}

// Trim drops all retained tokens with offset < before_offset.
func (s *Service) Trim(ctx context.Context, req *v1.TrimRequest) (*v1.TrimResponse, error) {
	channel := req.GetChannel()
	if err := store.ValidateChannelName(channel); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	earliest, removed, err := s.store.Trim(ctx, channel, req.GetBeforeOffset())
	if err != nil {
		return nil, s.map_store_error("Trim", err)
	}
	return &v1.TrimResponse{
		EarliestOffset: earliest,
		Trimmed:        uint32(removed), // bounded by channel MaxMessages
	}, nil
}

// ClearChannel drops every retained token in a channel while keeping the
// channel itself (configuration and latest offset). Idempotency keys and
// consumer acknowledgement state are cleared as well.
func (s *Service) ClearChannel(ctx context.Context, req *v1.ClearChannelRequest) (*v1.ClearChannelResponse, error) {
	channel := req.GetChannel()
	if err := store.ValidateChannelName(channel); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	result, err := s.store.ClearChannel(ctx, channel)
	if err != nil {
		return nil, s.map_store_error("ClearChannel", err)
	}
	return &v1.ClearChannelResponse{
		Cleared:        uint32(result.Cleared),
		EarliestOffset: 0,
		LatestOffset:   result.LatestOffset,
	}, nil
}

// ResetChannel resets a channel to a freshly created state: offsets restart
// at 1 and all messages, idempotency keys and consumer acknowledgements are
// dropped. The channel keeps its retention policy unless a config is supplied.
func (s *Service) ResetChannel(ctx context.Context, req *v1.ResetChannelRequest) (*v1.ResetChannelResponse, error) {
	channel := req.GetChannel()
	if err := store.ValidateChannelName(channel); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	var cfg *store.ChannelConfig
	if req.GetConfig() != nil {
		converted, err := s.channel_config(req.GetConfig())
		if err != nil {
			return nil, err
		}
		cfg = &converted
	}
	info, err := s.store.ResetChannel(ctx, channel, cfg)
	if err != nil {
		return nil, s.map_store_error("ResetChannel", err)
	}
	return &v1.ResetChannelResponse{Channel: channel_description(info)}, nil
}

// validateTokenInput enforces the token size limits shared by Publish and
// PublishBatch. label identifies the token in error messages.
func (s *Service) validate_token_input(label string, token *v1.TokenInput) error {
	if token == nil {
		return connect.Errorf(connect.CodeInvalidArgument, "%s is required", label)
	}
	if size := len(token.GetPayload()); size > s.cfg.MaxPayloadBytes {
		return connect.Errorf(connect.CodeInvalidArgument,
			"%s payload is %d bytes, exceeds the maximum of %d", label, size, s.cfg.MaxPayloadBytes)
	}
	if key := token.GetIdempotencyKey(); len(key) > maxIdempotencyKeyBytes {
		return connect.Errorf(connect.CodeInvalidArgument,
			"%s idempotency key is %d bytes, exceeds the maximum of %d", label, len(key), maxIdempotencyKeyBytes)
	}
	metadata := token.GetMetadata()
	if len(metadata) > maxMetadataEntries {
		return connect.Errorf(connect.CodeInvalidArgument,
			"%s has %d metadata entries, exceeds the maximum of %d", label, len(metadata), maxMetadataEntries)
	}
	for key, value := range metadata {
		if len(key) > maxMetadataFieldBytes {
			return connect.Errorf(connect.CodeInvalidArgument,
				"%s metadata key is %d bytes, exceeds the maximum of %d", label, len(key), maxMetadataFieldBytes)
		}
		if len(value) > maxMetadataFieldBytes {
			return connect.Errorf(connect.CodeInvalidArgument,
				"%s metadata value is %d bytes, exceeds the maximum of %d", label, len(value), maxMetadataFieldBytes)
		}
	}
	return nil
}

// mapStoreError converts a store error to a Connect error. Already-mapped
// errors are returned unchanged. Unknown errors are logged and hidden behind a
// generic internal error.
func (s *Service) map_store_error(op string, err error) error {
	if err == nil {
		return nil
	}
	var connectErr *connect.Error
	if errors.As(err, &connectErr) {
		return err
	}
	switch {
	case errors.Is(err, store.ErrInvalidArgument):
		return connect.NewError(connect.CodeInvalidArgument, err.Error()).WithCause(err)
	case errors.Is(err, store.ErrChannelNotFound):
		return connect.NewError(connect.CodeNotFound, err.Error()).WithCause(err)
	case errors.Is(err, store.ErrChannelExists):
		return connect.NewError(connect.CodeAlreadyExists, err.Error()).WithCause(err)
	case errors.Is(err, store.ErrClosed):
		return connect.NewError(connect.CodeUnavailable, err.Error()).WithCause(err)
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, err.Error()).WithCause(err)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, err.Error()).WithCause(err)
	}
	return s.internal_error(op, err)
}

// internalError reports an unexpected failure, logs it locally, and returns a
// generic error so implementation details never reach the wire.
func (s *Service) internal_error(op string, err error) error {
	s.logger.Error("queue: unexpected failure", "op", op, "error", err)
	return connect.NewError(connect.CodeInternal, "internal storage error").WithCause(err)
}

// to_store_token_input converts a protobuf token input into its store form. The
// store copies payloads and metadata, so the protobuf buffers can be reused.
func to_store_token_input(token *v1.TokenInput) store.TokenInput {
	return store.TokenInput{
		Payload:        token.GetPayload(),
		IdempotencyKey: token.GetIdempotencyKey(),
		Metadata:       token.GetMetadata(),
	}
}

// channel_description converts a store channel snapshot into its protobuf form.
func channel_description(info store.ChannelInfo) *v1.ChannelDescription {
	return &v1.ChannelDescription{
		Channel:        info.Name,
		EarliestOffset: info.EarliestOffset,
		LatestOffset:   info.LatestOffset,
		Count:          count_to_uint64(info.Count),
		CreatedAt:      timestamppb.New(info.CreatedAt),
		Config: &v1.ChannelConfig{
			MaxMessages: uint32(info.Config.MaxMessages),
			TtlSeconds:  int64(info.Config.TTL / time.Second),
		},
		ConsumerCount: count_to_uint32(info.ConsumerCount),
	}
}

// count_to_uint64 defensively converts a non-negative count, never wrapping on
// unexpected negative store values.
func count_to_uint64(count int) uint64 {
	if count < 0 {
		return 0
	}
	return uint64(count)
}

// count_to_uint32 defensively converts a non-negative count.
func count_to_uint32(count int) uint32 {
	if count < 0 {
		return 0
	}
	return uint32(count)
}
