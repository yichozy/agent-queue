// Package store defines the storage contract behind the queue service and hosts
// the in-memory implementation used by the server.
//
// The store is intentionally small: per-channel append-only logs with monotonic
// offsets, retention trimming, consumer acknowledgement state, and a watch
// primitive that lets streaming subscribers wait for new data without polling.
package store

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"
)

// Sentinel errors returned by Store implementations. Use errors.Is to compare.
var (
	// ErrChannelNotFound is returned when an operation targets a channel that
	// does not exist (and the operation does not auto-create channels).
	ErrChannelNotFound = errors.New("store: channel not found")
	// ErrChannelExists is returned by CreateChannel when the channel is already
	// present.
	ErrChannelExists = errors.New("store: channel already exists")
	// ErrClosed is returned after Close has been called.
	ErrClosed = errors.New("store: closed")
	// ErrInvalidArgument wraps malformed requests such as a bad channel name, a
	// bad consumer id, a negative read limit, or an acknowledgement of offset 0.
	ErrInvalidArgument = errors.New("store: invalid argument")
)

const (
	// MaxChannelNameLen is the maximum accepted channel name length.
	MaxChannelNameLen = 128
	// MaxConsumerIDLen is the maximum accepted consumer id length.
	MaxConsumerIDLen = 128
)

var (
	channelNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	consumerIDPattern  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:@-]{0,127}$`)
)

// ValidateChannelName reports whether name is a valid channel name. Valid names
// are 1..128 bytes of [A-Za-z0-9], '.', '_', ':' or '-', and must start with an
// alphanumeric byte.
func ValidateChannelName(name string) error {
	if !channelNamePattern.MatchString(name) {
		return fmt.Errorf("%w: invalid channel name %q", ErrInvalidArgument, name)
	}
	return nil
}

// ValidateConsumerID reports whether id is a valid consumer id. Valid ids are
// 1..128 bytes of [A-Za-z0-9], '.', '_', ':', '@' or '-', and must start with
// an alphanumeric byte.
func ValidateConsumerID(id string) error {
	if !consumerIDPattern.MatchString(id) {
		return fmt.Errorf("%w: invalid consumer id %q", ErrInvalidArgument, id)
	}
	return nil
}

// TokenInput is the producer-supplied part of a token. Payload and Metadata are
// copied by the store; callers may reuse their buffers after Append returns.
type TokenInput struct {
	Payload        []byte
	IdempotencyKey string
	Metadata       map[string]string
}

// Token is a stored, offset-addressed token. The store owns the contents of
// Payload and Metadata; callers must treat them as read-only.
type Token struct {
	Offset         uint64
	Payload        []byte
	IdempotencyKey string
	Metadata       map[string]string
	PublishedAt    time.Time
}

// ChannelConfig is the retention policy for one channel.
type ChannelConfig struct {
	// MaxMessages is the maximum number of tokens kept. 0 means unlimited.
	MaxMessages int
	// TTL is the maximum age of retained tokens. 0 means no expiry.
	TTL time.Duration
}

// ChannelInfo is an immutable snapshot of a channel's metadata.
//
// Offsets never reset while a channel exists. LatestOffset is the highest
// offset ever assigned, even if all tokens have since been trimmed; it is 0
// only for a channel that has never received a token. EarliestOffset is the
// first retained offset, or 0 when no token is currently retained.
type ChannelInfo struct {
	Name           string
	EarliestOffset uint64
	LatestOffset   uint64
	Count          int
	CreatedAt      time.Time
	Config         ChannelConfig
	ConsumerCount  int
}

// ClearResult describes the outcome of ClearChannel.
type ClearResult struct {
	// Cleared is the number of retained tokens that were dropped.
	Cleared int
	// LatestOffset is the channel's highest assigned offset. It never
	// decreases, so the next appended token gets LatestOffset + 1.
	LatestOffset uint64
}

// AppendResult describes the outcome of one input passed to Append.
type AppendResult struct {
	// Offset is the offset assigned to the input, or the original token's
	// offset when Duplicate is true.
	Offset uint64
	// Duplicate is true when IdempotencyKey matched an earlier token in the
	// same channel and nothing was appended.
	Duplicate bool
}

// Store is the persistence contract used by the queue service.
//
// Offset rules shared by all methods:
//   - offsets start at 1 and increase by one per appended token;
//   - offsets never reset for the lifetime of a channel, including after
//     trimming or TTL expiry;
//   - a channel with no retained tokens has EarliestOffset == 0 and the next
//     appended token receives LatestOffset + 1.
type Store interface {
	// CreateChannel creates a channel with the given retention policy. It
	// returns ErrChannelExists if the channel is already present.
	CreateChannel(ctx context.Context, name string, cfg ChannelConfig) (ChannelInfo, error)

	// EnsureChannel returns the existing channel, or creates it with cfg when
	// absent.
	EnsureChannel(ctx context.Context, name string, cfg ChannelConfig) (ChannelInfo, error)

	// Append appends inputs to a channel atomically and returns one result per
	// input, in order. The channel is created with the store's default
	// retention policy when it does not exist yet.
	//
	// Inputs with a non-empty IdempotencyKey that was already used on this
	// channel are not appended; their result carries the original offset and
	// Duplicate == true. Duplicate detection also works for repeated keys
	// inside one batch.
	Append(ctx context.Context, channel string, inputs []TokenInput) ([]AppendResult, error)

	// Read returns up to max retained tokens with offset >= from, in ascending
	// offset order. max must be > 0 unless the channel is empty; a typical cap
	// is 1000. If from is below the earliest retained offset, reading starts at
	// the earliest retained token. If the channel has no retained tokens, Read
	// returns an empty slice and nil error.
	Read(ctx context.Context, channel string, from uint64, max int) ([]Token, error)

	// Info returns a metadata snapshot for one channel, or
	// ErrChannelNotFound.
	Info(ctx context.Context, channel string) (ChannelInfo, error)

	// List returns metadata snapshots for all channels, ordered by name.
	List(ctx context.Context) ([]ChannelInfo, error)

	// Watch returns a channel that is closed on the next append to channel.
	// The returned channel is replaced after every append, so callers must
	// re-register after each wakeup. To avoid lost wakeups, callers should
	// Read before and after registering, and only block once the second Read
	// is empty.
	//
	// Watch returns ErrChannelNotFound if the channel does not exist and
	// ErrClosed after Close.
	Watch(channel string) (<-chan struct{}, error)

	// Ack records offset as the highest fully processed offset for
	// (channel, consumerID). Acknowledgement is monotonic: the stored value is
	// max(previous, offset). It returns the resulting acknowledged offset.
	// offset must be > 0; consumerID must be valid per ValidateConsumerID.
	// Ack returns ErrChannelNotFound for an unknown channel.
	Ack(ctx context.Context, channel, consumerID string, offset uint64) (uint64, error)

	// AckedOffset returns the last acknowledged offset for (channel,
	// consumerID). ok is false when the consumer has no recorded
	// acknowledgement (including an unknown channel).
	AckedOffset(ctx context.Context, channel, consumerID string) (offset uint64, ok bool, err error)

	// Trim removes all retained tokens with offset < beforeOffset and returns
	// the new earliest retained offset (0 when the channel is now empty) plus
	// the number of removed tokens. Trimming does not change LatestOffset.
	Trim(ctx context.Context, channel string, beforeOffset uint64) (earliest uint64, removed int, err error)

	// ClearChannel drops every token currently retained in channel, together
	// with their idempotency keys and all consumer acknowledgement state. The
	// channel's configuration and LatestOffset are preserved, so the next
	// appended token continues from LatestOffset + 1.
	//
	// Tokens that are already logically expired by TTL are flushed first and
	// are not included in ClearResult.Cleared. ClearChannel returns
	// ErrChannelNotFound for an unknown channel and is idempotent on an empty
	// channel (Cleared == 0).
	ClearChannel(ctx context.Context, channel string) (ClearResult, error)

	// ResetChannel resets channel to a freshly created, empty state while
	// keeping its name: every retained token, idempotency key and consumer
	// acknowledgement is dropped, the offset counter restarts at 1, and
	// CreatedAt is refreshed.
	//
	// When cfg is nil the channel keeps its current retention policy;
	// otherwise the policy is replaced. The returned ChannelInfo is the
	// post-reset snapshot (EarliestOffset 0, LatestOffset 0, Count 0).
	// ResetChannel returns ErrChannelNotFound for an unknown channel.
	ResetChannel(ctx context.Context, channel string, cfg *ChannelConfig) (ChannelInfo, error)

	// Close releases resources and makes further operations return ErrClosed.
	// It is safe to call Close more than once.
	Close() error
}
