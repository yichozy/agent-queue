package store

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"time"
)

const (
	// maxAutoSweepInterval caps the automatically derived TTL sweep interval.
	maxAutoSweepInterval = 30 * time.Second
	// minAutoSweepInterval floors the automatically derived TTL sweep interval
	// so a very short TTL cannot turn the sweeper into a busy loop.
	minAutoSweepInterval = time.Millisecond
)

// MemoryConfig configures a Memory store. The zero value is usable: channels
// get unlimited retention, the clock is time.Now, the background TTL sweeper
// runs at an interval derived from the configured TTLs, and both idempotency
// key state and consumer ack state are unbounded.
type MemoryConfig struct {
	// DefaultChannelConfig is the retention policy applied when Append or
	// EnsureChannel auto-creates a channel. It is not validated by NewMemory:
	// negative values are treated as zero (unlimited / no expiry).
	DefaultChannelConfig ChannelConfig
	// SweepInterval controls how often the background TTL sweeper runs. Zero
	// selects an interval automatically (the smallest non-zero TTL divided by
	// two, capped at 30s); a negative value disables the background sweeper
	// entirely, leaving TTL expiry entirely lazy (on Append, Read, Info, List
	// and Trim).
	SweepInterval time.Duration
	// Clock supplies the current time. It must be safe for concurrent use and
	// should not move backwards: retained tokens are assumed to be ordered by
	// PublishedAt, which lets TTL expiry drop a prefix instead of scanning the
	// whole channel. nil means time.Now.
	Clock func() time.Time
	// MaxIdempotencyKeysPerChannel caps the number of remembered idempotency
	// keys per channel. When the cap is exceeded the oldest keys are forgotten
	// (their tokens are kept); re-publishing a forgotten key appends a new
	// token. Zero means unlimited.
	MaxIdempotencyKeysPerChannel int
	// MaxConsumersPerChannel caps the number of consumer acknowledgement
	// entries kept per channel. When the cap is exceeded the oldest consumer
	// ids are evicted. Zero means unlimited.
	MaxConsumersPerChannel int
	// Logger receives debug logs. nil means a discard logger.
	Logger *slog.Logger
}

// Memory is an in-memory Store implementation.
//
// Concurrency: a registry lock guards the set of channels and the closed flag;
// every channel additionally has its own mutex guarding its log, offsets,
// idempotency keys, acknowledgements and watch channel. Callers may therefore
// use one Memory from any number of goroutines.
//
// Ownership: Append copies payload bytes and metadata maps, so producer buffers
// can be reused afterwards. Tokens retained by the store are never mutated.
// Read returns token structs whose Payload and Metadata refer to the stored
// data; callers must treat them as read-only.
type Memory struct {
	mu       sync.RWMutex
	channels map[string]*channel
	closed   bool

	cfg    MemoryConfig
	clock  func() time.Time
	logger *slog.Logger

	sweepWake      chan struct{}
	stop           chan struct{}
	sweeperStarted bool
	wg             sync.WaitGroup
	closeOnce      sync.Once
}

// Memory implements Store.
var _ Store = (*Memory)(nil)

// NewMemory returns an empty, ready-to-use in-memory store.
func NewMemory(cfg MemoryConfig) *Memory {
	// Normalise impossible retention values instead of failing: NewMemory has
	// no error result and the store must stay operational.
	if cfg.DefaultChannelConfig.MaxMessages < 0 {
		cfg.DefaultChannelConfig.MaxMessages = 0
	}
	if cfg.DefaultChannelConfig.TTL < 0 {
		cfg.DefaultChannelConfig.TTL = 0
	}
	if cfg.MaxIdempotencyKeysPerChannel < 0 {
		cfg.MaxIdempotencyKeysPerChannel = 0
	}
	if cfg.MaxConsumersPerChannel < 0 {
		cfg.MaxConsumersPerChannel = 0
	}

	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	return &Memory{
		channels:  make(map[string]*channel),
		cfg:       cfg,
		clock:     clock,
		logger:    logger,
		sweepWake: make(chan struct{}, 1),
		stop:      make(chan struct{}),
	}
}

// gate performs the cheap preconditions shared by all context-aware methods:
// the store must be open and the context must not be done. The closed check
// comes first so that every operation reports ErrClosed after Close.
func (m *Memory) gate(ctx context.Context) error {
	m.mu.RLock()
	closed := m.closed
	m.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

// existingChannel returns an existing channel. It reports ErrClosed if the
// store was closed concurrently and ErrChannelNotFound if the channel is
// unknown. Channels are never deleted, so the returned pointer stays valid.
func (m *Memory) existing_channel(name string) (*channel, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, ErrClosed
	}
	ch, ok := m.channels[name]
	if !ok {
		return nil, ErrChannelNotFound
	}
	return ch, nil
}

// channelForAppend returns the named channel, auto-creating it with cfg when
// absent. Creation is serialised so racing producers observe one channel.
func (m *Memory) channel_for_append(name string, cfg ChannelConfig) (*channel, error) {
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, ErrClosed
	}
	if ch, ok := m.channels[name]; ok {
		m.mu.RUnlock()
		return ch, nil
	}
	m.mu.RUnlock()

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, ErrClosed
	}
	if ch, ok := m.channels[name]; ok {
		return ch, nil
	}
	return m.create_channel_locked(name, cfg), nil
}

// createChannelLocked adds a new channel to the registry. The caller must hold
// m.mu for writing. It also starts the TTL sweeper if this channel needs it.
func (m *Memory) create_channel_locked(name string, cfg ChannelConfig) *channel {
	ch := new_channel(name, cfg, m.clock())
	m.channels[name] = ch
	if ch.cfg.TTL > 0 {
		m.start_sweeper_locked()
		m.signal_sweep()
	}
	return ch
}

// startSweeperLocked launches the background TTL sweeper at most once. The
// caller must hold m.mu for writing.
func (m *Memory) start_sweeper_locked() {
	if m.sweeperStarted || m.closed || m.cfg.SweepInterval < 0 {
		return
	}
	m.sweeperStarted = true
	m.wg.Add(1)
	go m.sweep_loop()
}

// signalSweep nudges the sweeper so it can recompute its interval after a
// channel with a TTL is created. It never blocks.
func (m *Memory) signal_sweep() {
	select {
	case m.sweepWake <- struct{}{}:
	default:
	}
}

// nextSweepWait reports how long the sweeper should sleep before its next pass.
// It returns 0 when no channel has a TTL (or the store is closed), meaning the
// sweeper should block until it is woken or stopped.
func (m *Memory) next_sweep_wait() time.Duration {
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return 0
	}
	var minTTL time.Duration
	for _, ch := range m.channels {
		ch.mu.Lock()
		ttl := ch.cfg.TTL
		ch.mu.Unlock()
		if ttl > 0 && (minTTL == 0 || ttl < minTTL) {
			minTTL = ttl
		}
	}
	m.mu.RUnlock()

	if minTTL <= 0 {
		return 0
	}
	if m.cfg.SweepInterval > 0 {
		return m.cfg.SweepInterval
	}
	wait := minTTL / 2
	if wait <= 0 {
		wait = minAutoSweepInterval
	}
	if wait > maxAutoSweepInterval {
		wait = maxAutoSweepInterval
	}
	return wait
}

// sweepLoop periodically expires TTL'd tokens. It exits when Close closes the
// stop channel.
func (m *Memory) sweep_loop() {
	defer m.wg.Done()

	timer := time.NewTimer(time.Hour)
	defer timer.Stop()

	for {
		wait := m.next_sweep_wait()
		if wait <= 0 {
			select {
			case <-m.stop:
				return
			case <-m.sweepWake:
			}
			continue
		}

		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(wait)

		select {
		case <-m.stop:
			return
		case <-m.sweepWake:
			// A new TTL'd channel appeared; recompute the interval.
		case <-timer.C:
			m.sweep_expired()
		}
	}
}

// sweepExpired drops TTL-expired tokens from every channel. It uses a single
// clock reading for all channels.
func (m *Memory) sweep_expired() {
	now := m.clock()

	m.mu.RLock()
	channels := make([]*channel, 0, len(m.channels))
	for _, ch := range m.channels {
		channels = append(channels, ch)
	}
	m.mu.RUnlock()

	swept := 0
	for _, ch := range channels {
		ch.mu.Lock()
		swept += ch.purge_expired_locked(now)
		ch.mu.Unlock()
	}
	if swept > 0 {
		m.logger.Debug("store: swept expired tokens", "tokens", swept)
	}
}

// CreateChannel implements Store.
func (m *Memory) CreateChannel(ctx context.Context, name string, cfg ChannelConfig) (ChannelInfo, error) {
	if err := m.gate(ctx); err != nil {
		return ChannelInfo{}, err
	}
	if err := ValidateChannelName(name); err != nil {
		return ChannelInfo{}, err
	}
	if err := validate_channel_config(cfg); err != nil {
		return ChannelInfo{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ChannelInfo{}, ErrClosed
	}
	if _, ok := m.channels[name]; ok {
		return ChannelInfo{}, ErrChannelExists
	}
	ch := m.create_channel_locked(name, cfg)
	ch.mu.Lock()
	info := ch.info_locked()
	ch.mu.Unlock()
	return info, nil
}

// EnsureChannel implements Store.
func (m *Memory) EnsureChannel(ctx context.Context, name string, cfg ChannelConfig) (ChannelInfo, error) {
	if err := m.gate(ctx); err != nil {
		return ChannelInfo{}, err
	}
	if err := ValidateChannelName(name); err != nil {
		return ChannelInfo{}, err
	}
	if err := validate_channel_config(cfg); err != nil {
		return ChannelInfo{}, err
	}

	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return ChannelInfo{}, ErrClosed
	}
	ch, ok := m.channels[name]
	m.mu.RUnlock()
	if ok {
		return ch.snapshot(m.clock()), nil
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return ChannelInfo{}, ErrClosed
	}
	if ch, ok := m.channels[name]; ok {
		m.mu.Unlock()
		return ch.snapshot(m.clock()), nil
	}
	ch = m.create_channel_locked(name, cfg)
	m.mu.Unlock()
	return ch.snapshot(m.clock()), nil
}

// Append implements Store.
func (m *Memory) Append(ctx context.Context, name string, inputs []TokenInput) ([]AppendResult, error) {
	if err := m.gate(ctx); err != nil {
		return nil, err
	}
	if err := ValidateChannelName(name); err != nil {
		return nil, err
	}

	ch, err := m.channel_for_append(name, m.cfg.DefaultChannelConfig)
	if err != nil {
		return nil, err
	}

	now := m.clock()
	results := make([]AppendResult, len(inputs))

	ch.mu.Lock()
	defer ch.mu.Unlock()

	// Tokens whose TTL elapsed are logically gone; their idempotency keys must
	// be forgotten before dedupe so a retry after expiry appends anew.
	ch.purge_expired_locked(now)

	appended := 0
	for i, in := range inputs {
		if in.IdempotencyKey != "" {
			if entry, ok := ch.keys[in.IdempotencyKey]; ok {
				results[i] = AppendResult{Offset: entry.offset, Duplicate: true}
				continue
			}
		}

		ch.latest++
		token := Token{
			Offset:         ch.latest,
			Payload:        clone_bytes(in.Payload),
			IdempotencyKey: in.IdempotencyKey,
			Metadata:       clone_metadata(in.Metadata),
			PublishedAt:    now,
		}
		ch.tokens = append(ch.tokens, token)
		if token.IdempotencyKey != "" {
			elem := ch.keyOrder.PushBack(keyRef{key: token.IdempotencyKey, offset: token.Offset})
			ch.keys[token.IdempotencyKey] = &idempotencyEntry{offset: token.Offset, elem: elem}
		}
		results[i] = AppendResult{Offset: token.Offset}
		appended++
	}

	if appended > 0 {
		ch.enforce_retention_locked()
		ch.enforce_idempotency_cap_locked(m.cfg.MaxIdempotencyKeysPerChannel)
		ch.notify_locked()
	}
	return results, nil
}

// Read implements Store.
func (m *Memory) Read(ctx context.Context, name string, from uint64, max int) ([]Token, error) {
	if err := m.gate(ctx); err != nil {
		return nil, err
	}
	if err := ValidateChannelName(name); err != nil {
		return nil, err
	}
	if max < 0 {
		return nil, fmt.Errorf("%w: read limit must not be negative: %d", ErrInvalidArgument, max)
	}
	ch, err := m.existing_channel(name)
	if err != nil {
		return nil, err
	}

	now := m.clock()
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.purge_expired_locked(now)

	earliest, count := ch.offsets_locked()
	if count == 0 || max == 0 {
		return []Token{}, nil
	}

	start := 0
	if from > earliest {
		skip := from - earliest
		if skip >= uint64(count) {
			return []Token{}, nil
		}
		start = int(skip)
	}

	end := count
	if max < count-start {
		end = start + max
	}

	out := make([]Token, end-start)
	copy(out, ch.tokens[ch.head+start:ch.head+end])
	return out, nil
}

// Info implements Store.
func (m *Memory) Info(ctx context.Context, name string) (ChannelInfo, error) {
	if err := m.gate(ctx); err != nil {
		return ChannelInfo{}, err
	}
	if err := ValidateChannelName(name); err != nil {
		return ChannelInfo{}, err
	}
	ch, err := m.existing_channel(name)
	if err != nil {
		return ChannelInfo{}, err
	}
	return ch.snapshot(m.clock()), nil
}

// List implements Store.
func (m *Memory) List(ctx context.Context) ([]ChannelInfo, error) {
	if err := m.gate(ctx); err != nil {
		return nil, err
	}

	now := m.clock()
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, ErrClosed
	}

	names := make([]string, 0, len(m.channels))
	for name := range m.channels {
		names = append(names, name)
	}
	sort.Strings(names)

	infos := make([]ChannelInfo, 0, len(names))
	for _, name := range names {
		infos = append(infos, m.channels[name].snapshot(now))
	}
	return infos, nil
}

// Watch implements Store.
func (m *Memory) Watch(name string) (<-chan struct{}, error) {
	if err := m.gate(nil); err != nil {
		return nil, err
	}
	if err := ValidateChannelName(name); err != nil {
		return nil, err
	}
	ch, err := m.existing_channel(name)
	if err != nil {
		return nil, err
	}

	ch.mu.Lock()
	watch := ch.watch
	ch.mu.Unlock()
	return watch, nil
}

// Ack implements Store.
func (m *Memory) Ack(ctx context.Context, name, consumerID string, offset uint64) (uint64, error) {
	if err := m.gate(ctx); err != nil {
		return 0, err
	}
	if err := ValidateChannelName(name); err != nil {
		return 0, err
	}
	if err := ValidateConsumerID(consumerID); err != nil {
		return 0, err
	}
	if offset == 0 {
		return 0, fmt.Errorf("%w: ack offset must be greater than zero", ErrInvalidArgument)
	}
	ch, err := m.existing_channel(name)
	if err != nil {
		return 0, err
	}

	ch.mu.Lock()
	defer ch.mu.Unlock()

	if entry, ok := ch.acked[consumerID]; ok {
		if offset > entry.offset {
			entry.offset = offset
		}
		return entry.offset, nil
	}

	elem := ch.ackOrder.PushBack(consumerID)
	ch.acked[consumerID] = &ackEntry{offset: offset, elem: elem}
	ch.enforce_consumer_cap_locked(m.cfg.MaxConsumersPerChannel)
	return offset, nil
}

// AckedOffset implements Store.
func (m *Memory) AckedOffset(ctx context.Context, name, consumerID string) (uint64, bool, error) {
	if err := m.gate(ctx); err != nil {
		return 0, false, err
	}
	if err := ValidateChannelName(name); err != nil {
		return 0, false, err
	}
	if err := ValidateConsumerID(consumerID); err != nil {
		return 0, false, err
	}

	ch, err := m.existing_channel(name)
	if err != nil {
		if errors.Is(err, ErrChannelNotFound) {
			// Contract: an unknown channel simply has no acknowledgement.
			return 0, false, nil
		}
		return 0, false, err
	}

	ch.mu.Lock()
	defer ch.mu.Unlock()
	entry, ok := ch.acked[consumerID]
	if !ok {
		return 0, false, nil
	}
	return entry.offset, true, nil
}

// Trim implements Store.
func (m *Memory) Trim(ctx context.Context, name string, beforeOffset uint64) (uint64, int, error) {
	if err := m.gate(ctx); err != nil {
		return 0, 0, err
	}
	if err := ValidateChannelName(name); err != nil {
		return 0, 0, err
	}
	ch, err := m.existing_channel(name)
	if err != nil {
		return 0, 0, err
	}

	now := m.clock()
	ch.mu.Lock()
	defer ch.mu.Unlock()

	// Trim also flushes logically expired tokens, but only tokens removed by the
	// requested offset are counted as "removed" by this call.
	ch.purge_expired_locked(now)
	removed := ch.trim_before_locked(beforeOffset)
	earliest, _ := ch.offsets_locked()
	return earliest, removed, nil
}

// ClearChannel implements Store.
func (m *Memory) ClearChannel(ctx context.Context, name string) (ClearResult, error) {
	if err := m.gate(ctx); err != nil {
		return ClearResult{}, err
	}
	if err := ValidateChannelName(name); err != nil {
		return ClearResult{}, err
	}
	ch, err := m.existing_channel(name)
	if err != nil {
		return ClearResult{}, err
	}

	now := m.clock()
	ch.mu.Lock()
	defer ch.mu.Unlock()

	// Flush expired tokens first: they are already logically gone and must
	// not inflate the reported count.
	ch.purge_expired_locked(now)
	cleared := ch.clear_locked()
	return ClearResult{Cleared: cleared, LatestOffset: ch.latest}, nil
}

// ResetChannel implements Store.
func (m *Memory) ResetChannel(ctx context.Context, name string, cfg *ChannelConfig) (ChannelInfo, error) {
	if err := m.gate(ctx); err != nil {
		return ChannelInfo{}, err
	}
	if err := ValidateChannelName(name); err != nil {
		return ChannelInfo{}, err
	}
	if cfg != nil {
		if err := validate_channel_config(*cfg); err != nil {
			return ChannelInfo{}, err
		}
	}

	ch, err := m.existing_channel(name)
	if err != nil {
		return ChannelInfo{}, err
	}

	// A reset may introduce a TTL. Registry work happens before taking the
	// channel lock so the registry -> channel lock order stays consistent.
	if cfg != nil && cfg.TTL > 0 {
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return ChannelInfo{}, ErrClosed
		}
		m.start_sweeper_locked()
		m.mu.Unlock()
	}

	now := m.clock()
	ch.mu.Lock()
	defer ch.mu.Unlock()

	if cfg != nil {
		ch.cfg = *cfg
	}
	ch.clear_locked()
	ch.latest = 0
	ch.createdAt = now
	if cfg != nil {
		// Recompute the sweeper cadence for the new policy.
		m.signal_sweep()
	}
	return ch.info_locked(), nil
}

// Close implements Store. It stops the background sweeper and idempotently
// marks the store closed; afterwards every method returns ErrClosed.
//
// Existing watch channels are not signalled by Close: per the Watch contract a
// watch channel is closed on the next append. Streaming callers should also
// select on their request context while waiting.
func (m *Memory) Close() error {
	m.closeOnce.Do(func() {
		m.mu.Lock()
		m.closed = true
		m.mu.Unlock()

		close(m.stop)
		m.wg.Wait()
		m.logger.Debug("store: closed")
	})
	return nil
}

// validate_channel_config rejects malformed retention policies.
func validate_channel_config(cfg ChannelConfig) error {
	if cfg.MaxMessages < 0 {
		return fmt.Errorf("%w: channel max messages must not be negative: %d", ErrInvalidArgument, cfg.MaxMessages)
	}
	if cfg.TTL < 0 {
		return fmt.Errorf("%w: channel ttl must not be negative: %s", ErrInvalidArgument, cfg.TTL)
	}
	return nil
}

// channel is one append-only token log plus its retention, idempotency, ack
// and watch state. All fields are guarded by mu.
type channel struct {
	mu sync.Mutex

	name      string
	cfg       ChannelConfig
	createdAt time.Time

	// latest is the highest offset ever assigned; it never decreases, even
	// when tokens are trimmed or expire.
	latest uint64

	// tokens holds the retained tokens; only tokens[head:] are live. Retention
	// mechanisms only ever drop a prefix, so the live window stays contiguous.
	tokens []Token
	head   int

	// keys maps an idempotency key to the offset of the token that claimed it.
	// keyOrder keeps the same keys in insertion order so the oldest entry can
	// be evicted when MaxIdempotencyKeysPerChannel is exceeded.
	keys     map[string]*idempotencyEntry
	keyOrder list.List // elements are keyRef

	// acked maps a consumer id to its highest acknowledged offset. ackOrder
	// keeps the ids in first-ack order for MaxConsumersPerChannel eviction.
	acked    map[string]*ackEntry
	ackOrder list.List // elements are string consumer ids

	// watch is closed and replaced by every append that actually stores a
	// token. watchers are callers holding the previous channel; there is no
	// registry and therefore nothing to clean up.
	watch chan struct{}
}

type idempotencyEntry struct {
	offset uint64
	elem   *list.Element
}

type keyRef struct {
	key    string
	offset uint64
}

type ackEntry struct {
	offset uint64
	elem   *list.Element
}

func new_channel(name string, cfg ChannelConfig, now time.Time) *channel {
	return &channel{
		name:      name,
		cfg:       cfg,
		createdAt: now,
		keys:      make(map[string]*idempotencyEntry),
		acked:     make(map[string]*ackEntry),
		watch:     make(chan struct{}),
	}
}

// countLocked returns the number of retained tokens.
func (c *channel) count_locked() int {
	return len(c.tokens) - c.head
}

// offsetsLocked returns the earliest retained offset (0 when empty) and the
// number of retained tokens.
func (c *channel) offsets_locked() (earliest uint64, count int) {
	count = c.count_locked()
	if count == 0 {
		return 0, 0
	}
	return c.tokens[c.head].Offset, count
}

// infoLocked returns a metadata snapshot. The caller must hold c.mu.
func (c *channel) info_locked() ChannelInfo {
	earliest, count := c.offsets_locked()
	return ChannelInfo{
		Name:           c.name,
		EarliestOffset: earliest,
		LatestOffset:   c.latest,
		Count:          count,
		CreatedAt:      c.createdAt,
		Config:         c.cfg,
		ConsumerCount:  len(c.acked),
	}
}

// snapshot locks the channel, expires TTL'd tokens, and returns its metadata.
func (c *channel) snapshot(now time.Time) ChannelInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.purge_expired_locked(now)
	return c.info_locked()
}

// notifyLocked closes the current watch channel and installs a fresh one so
// that the next append wakes exactly the callers that are waiting now.
func (c *channel) notify_locked() {
	close(c.watch)
	c.watch = make(chan struct{})
}

// purgeExpiredLocked drops retained tokens whose age is at least the channel
// TTL. Tokens are appended in clock order, so only a prefix can be expired; a
// token is expired once now.Sub(PublishedAt) >= TTL.
func (c *channel) purge_expired_locked(now time.Time) int {
	ttl := c.cfg.TTL
	if ttl <= 0 {
		return 0
	}
	expired := 0
	for i := c.head; i < len(c.tokens); i++ {
		if now.Sub(c.tokens[i].PublishedAt) < ttl {
			break
		}
		expired++
	}
	if expired > 0 {
		c.drop_front_locked(expired)
	}
	return expired
}

// enforceRetentionLocked enforces MaxMessages by dropping the oldest tokens.
func (c *channel) enforce_retention_locked() {
	if c.cfg.MaxMessages <= 0 {
		return
	}
	if excess := c.count_locked() - c.cfg.MaxMessages; excess > 0 {
		c.drop_front_locked(excess)
	}
}

// trimBeforeLocked drops retained tokens with offset < beforeOffset and
// returns how many were removed. LatestOffset is untouched.
func (c *channel) trim_before_locked(beforeOffset uint64) int {
	earliest, count := c.offsets_locked()
	if count == 0 || beforeOffset <= earliest {
		return 0
	}
	remove := beforeOffset - earliest
	if remove > uint64(count) {
		remove = uint64(count)
	}
	c.drop_front_locked(int(remove))
	return int(remove)
}

// dropFrontLocked removes the n oldest retained tokens, forgetting their
// idempotency keys and releasing references to their payloads.
func (c *channel) drop_front_locked(n int) {
	if n <= 0 {
		return
	}
	if count := c.count_locked(); n > count {
		n = count
	}
	if n == 0 {
		return
	}

	end := c.head + n
	for i := c.head; i < end; i++ {
		token := c.tokens[i]
		if token.IdempotencyKey != "" {
			c.remove_key_locked(token.IdempotencyKey, token.Offset)
		}
		// Zero the slot so trimmed payloads and metadata can be collected.
		c.tokens[i] = Token{}
	}
	c.head = end

	if c.head == len(c.tokens) {
		c.tokens = c.tokens[:0]
		c.head = 0
		return
	}
	c.compact_locked()
}

// clearLocked drops every retained token and all idempotency and
// acknowledgement state while preserving the channel configuration and its
// latest offset. It returns the number of dropped tokens.
func (c *channel) clear_locked() int {
	cleared := c.count_locked()
	c.drop_front_locked(cleared)
	// dropFrontLocked only forgets keys that belong to dropped tokens. Reset
	// both indexes wholesale so stale cap-evicted entries cannot resurrect an
	// old offset after a clear.
	c.keys = make(map[string]*idempotencyEntry)
	c.keyOrder.Init()
	c.acked = make(map[string]*ackEntry)
	c.ackOrder.Init()
	return cleared
}

// compactLocked moves the live window back to the start of the backing array
// once enough of the prefix has been consumed, amortising retention trimming.
func (c *channel) compact_locked() {
	const compactionThreshold = 64
	if c.head < compactionThreshold || c.head*2 < len(c.tokens) {
		return
	}
	live := copy(c.tokens, c.tokens[c.head:])
	for i := live; i < len(c.tokens); i++ {
		c.tokens[i] = Token{}
	}
	c.tokens = c.tokens[:live]
	c.head = 0
}

// removeKeyLocked forgets key only if it still maps to the given offset; a
// trimmed token must not delete a newer token's claim on the same key.
func (c *channel) remove_key_locked(key string, offset uint64) {
	entry, ok := c.keys[key]
	if !ok || entry.offset != offset {
		return
	}
	c.keyOrder.Remove(entry.elem)
	delete(c.keys, key)
}

// enforceIdempotencyCapLocked forgets the oldest idempotency keys beyond limit.
func (c *channel) enforce_idempotency_cap_locked(limit int) {
	if limit <= 0 {
		return
	}
	for len(c.keys) > limit {
		front := c.keyOrder.Front()
		if front == nil {
			return
		}
		ref := front.Value.(keyRef)
		c.keyOrder.Remove(front)
		delete(c.keys, ref.key)
	}
}

// enforceConsumerCapLocked evicts the oldest consumer ids beyond limit.
func (c *channel) enforce_consumer_cap_locked(limit int) {
	if limit <= 0 {
		return
	}
	for len(c.acked) > limit {
		front := c.ackOrder.Front()
		if front == nil {
			return
		}
		consumerID := front.Value.(string)
		c.ackOrder.Remove(front)
		delete(c.acked, consumerID)
	}
}

// clone_bytes returns an independent copy of b; nil stays nil.
func clone_bytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// clone_metadata returns an independent copy of m; nil stays nil.
func clone_metadata(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
