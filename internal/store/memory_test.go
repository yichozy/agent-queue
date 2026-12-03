package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

var testClockStart = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// fakeClock is a concurrency-safe clock advanced manually by tests.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func new_fake_clock() *fakeClock {
	return &fakeClock{now: testClockStart}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// new_test_store returns a store closed automatically at test cleanup.
func new_test_store(t *testing.T, cfg MemoryConfig) *Memory {
	t.Helper()
	m := NewMemory(cfg)
	t.Cleanup(func() { _ = m.Close() })
	return m
}

// new_clock_store returns a store driven by a fake clock.
func new_clock_store(t *testing.T, cfg MemoryConfig) (*Memory, *fakeClock) {
	t.Helper()
	clk := new_fake_clock()
	cfg.Clock = clk.Now
	return new_test_store(t, cfg), clk
}

func input(payload string) TokenInput {
	return TokenInput{Payload: []byte(payload)}
}

func must_append(t *testing.T, m *Memory, channel string, inputs ...TokenInput) []AppendResult {
	t.Helper()
	res, err := m.Append(context.Background(), channel, inputs)
	if err != nil {
		t.Fatalf("Append(%q, %d inputs) error = %v", channel, len(inputs), err)
	}
	if len(res) != len(inputs) {
		t.Fatalf("Append(%q) returned %d results for %d inputs", channel, len(res), len(inputs))
	}
	return res
}

func must_append_one(t *testing.T, m *Memory, channel, payload string) uint64 {
	t.Helper()
	return must_append(t, m, channel, input(payload))[0].Offset
}

func must_read(t *testing.T, m *Memory, channel string, from uint64, max int) []Token {
	t.Helper()
	tokens, err := m.Read(context.Background(), channel, from, max)
	if err != nil {
		t.Fatalf("Read(%q, %d, %d) error = %v", channel, from, max, err)
	}
	return tokens
}

func must_info(t *testing.T, m *Memory, channel string) ChannelInfo {
	t.Helper()
	info, err := m.Info(context.Background(), channel)
	if err != nil {
		t.Fatalf("Info(%q) error = %v", channel, err)
	}
	return info
}

func must_create_channel(t *testing.T, m *Memory, name string, cfg ChannelConfig) ChannelInfo {
	t.Helper()
	info, err := m.CreateChannel(context.Background(), name, cfg)
	if err != nil {
		t.Fatalf("CreateChannel(%q) error = %v", name, err)
	}
	return info
}

func must_ensure_channel(t *testing.T, m *Memory, name string, cfg ChannelConfig) ChannelInfo {
	t.Helper()
	info, err := m.EnsureChannel(context.Background(), name, cfg)
	if err != nil {
		t.Fatalf("EnsureChannel(%q) error = %v", name, err)
	}
	return info
}

func token_offsets(tokens []Token) []uint64 {
	offsets := make([]uint64, len(tokens))
	for i, tok := range tokens {
		offsets[i] = tok.Offset
	}
	return offsets
}

func require_offsets(t *testing.T, tokens []Token, want ...uint64) {
	t.Helper()
	got := token_offsets(tokens)
	if len(got) != len(want) {
		t.Fatalf("offsets = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("offsets = %v, want %v", got, want)
		}
	}
}

func require_open(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
		t.Fatal("watch channel is closed, want open")
	default:
	}
}

// require_closed polls until ch is closed, with a bounded deadline, so a lost
// wakeup fails the test instead of hanging it.
func require_closed(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	eventually(t, 2*time.Second, func() bool {
		select {
		case <-ch:
			return true
		default:
			return false
		}
	})
}

// eventually polls cond until it holds or the timeout expires.
func eventually(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("condition not satisfied before deadline")
		}
		time.Sleep(time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// offsets
// ---------------------------------------------------------------------------

func TestNewMemoryImplementsStore(t *testing.T) {
	var s Store = NewMemory(MemoryConfig{})
	if s == nil {
		t.Fatal("NewMemory returned nil")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}

func TestMemoryOffsetAssignmentContiguous(t *testing.T) {
	m, clk := new_clock_store(t, MemoryConfig{})
	now := clk.Now()

	res := must_append(t, m, "ch", input("a"), input("b"), input("c"))
	for i, want := range []uint64{1, 2, 3} {
		if res[i].Offset != want || res[i].Duplicate {
			t.Fatalf("result[%d] = %+v, want offset %d, duplicate false", i, res[i], want)
		}
	}

	info := must_info(t, m, "ch")
	wantInfo := ChannelInfo{
		Name:           "ch",
		EarliestOffset: 1,
		LatestOffset:   3,
		Count:          3,
		CreatedAt:      now,
		Config:         ChannelConfig{},
		ConsumerCount:  0,
	}
	if info != wantInfo {
		t.Fatalf("Info = %+v, want %+v", info, wantInfo)
	}

	res = must_append(t, m, "ch", input("d"), input("e"))
	if res[0].Offset != 4 || res[1].Offset != 5 {
		t.Fatalf("offsets after more appends = %d,%d, want 4,5", res[0].Offset, res[1].Offset)
	}

	tokens := must_read(t, m, "ch", 1, 100)
	require_offsets(t, tokens, 1, 2, 3, 4, 5)
	for i, tok := range tokens {
		want := fmt.Sprintf("%c", 'a'+i)
		if string(tok.Payload) != want {
			t.Fatalf("token %d payload = %q, want %q", i, tok.Payload, want)
		}
		if !tok.PublishedAt.Equal(now) {
			t.Fatalf("token %d published_at = %v, want %v", i, tok.PublishedAt, now)
		}
	}
}

func TestMemoryAppendBatchOrderAndTimestamps(t *testing.T) {
	m, clk := new_clock_store(t, MemoryConfig{})

	inputs := []TokenInput{
		{Payload: []byte("p0"), Metadata: map[string]string{"i": "0"}},
		{Payload: []byte("p1"), Metadata: map[string]string{"i": "1"}},
		{Payload: []byte("p2"), Metadata: map[string]string{"i": "2"}},
	}
	res := must_append(t, m, "batch", inputs...)
	for i := range res {
		if res[i].Offset != uint64(i+1) || res[i].Duplicate {
			t.Fatalf("result[%d] = %+v", i, res[i])
		}
	}

	tokens := must_read(t, m, "batch", 1, 10)
	require_offsets(t, tokens, 1, 2, 3)
	for i, tok := range tokens {
		if got := string(tok.Payload); got != fmt.Sprintf("p%d", i) {
			t.Fatalf("token %d payload = %q", i, got)
		}
		if got := tok.Metadata["i"]; got != fmt.Sprintf("%d", i) {
			t.Fatalf("token %d metadata = %v", i, tok.Metadata)
		}
		if !tok.PublishedAt.Equal(clk.Now()) {
			t.Fatalf("token %d published_at = %v, want %v", i, tok.PublishedAt, clk.Now())
		}
	}
}

// ---------------------------------------------------------------------------
// idempotency
// ---------------------------------------------------------------------------

func TestMemoryIdempotencySingle(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})

	first := must_append(t, m, "ch", TokenInput{Payload: []byte("one"), IdempotencyKey: "k1"})[0]
	if first.Offset != 1 || first.Duplicate {
		t.Fatalf("first = %+v", first)
	}
	second := must_append(t, m, "ch", TokenInput{Payload: []byte("one-again"), IdempotencyKey: "k1"})[0]
	if second.Offset != 1 || !second.Duplicate {
		t.Fatalf("second = %+v, want offset 1 duplicate", second)
	}

	info := must_info(t, m, "ch")
	if info.Count != 1 || info.LatestOffset != 1 {
		t.Fatalf("info = %+v, want count 1 latest 1", info)
	}
	tokens := must_read(t, m, "ch", 1, 10)
	require_offsets(t, tokens, 1)
	if string(tokens[0].Payload) != "one" {
		t.Fatalf("stored payload = %q, want original payload", tokens[0].Payload)
	}
}

func TestMemoryIdempotencyWithinBatch(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})

	first := must_append(t, m, "ch", TokenInput{Payload: []byte("k1"), IdempotencyKey: "k1"})[0]
	if first.Offset != 1 {
		t.Fatalf("first offset = %d, want 1", first.Offset)
	}

	inputs := []TokenInput{
		{Payload: []byte("k2-a"), IdempotencyKey: "k2"},
		{Payload: []byte("k2-b"), IdempotencyKey: "k2"},
		{Payload: []byte("plain")},
		{Payload: []byte("k1-again"), IdempotencyKey: "k1"},
		{Payload: []byte("k3"), IdempotencyKey: "k3"},
	}
	res := must_append(t, m, "ch", inputs...)

	want := []AppendResult{
		{Offset: 2, Duplicate: false},
		{Offset: 2, Duplicate: true},
		{Offset: 3, Duplicate: false},
		{Offset: 1, Duplicate: true},
		{Offset: 4, Duplicate: false},
	}
	for i := range want {
		if res[i] != want[i] {
			t.Fatalf("result[%d] = %+v, want %+v", i, res[i], want[i])
		}
	}

	info := must_info(t, m, "ch")
	if info.LatestOffset != 4 || info.Count != 4 {
		t.Fatalf("info = %+v, want latest 4 count 4", info)
	}
	tokens := must_read(t, m, "ch", 1, 10)
	require_offsets(t, tokens, 1, 2, 3, 4)
	wantPayloads := []string{"k1", "k2-a", "plain", "k3"}
	for i, tok := range tokens {
		if string(tok.Payload) != wantPayloads[i] {
			t.Fatalf("token %d payload = %q, want %q", i, tok.Payload, wantPayloads[i])
		}
	}
}

func TestMemoryIdempotencyEmptyKeyNeverDedupes(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})

	res := must_append(t, m, "ch", input("a"), input("b"))
	if res[0].Offset != 1 || res[1].Offset != 2 || res[0].Duplicate || res[1].Duplicate {
		t.Fatalf("results = %+v", res)
	}
}

func TestMemoryIdempotencyAfterTrim(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})

	first := must_append(t, m, "ch", TokenInput{Payload: []byte("keyed"), IdempotencyKey: "k1"})[0]
	if first.Offset != 1 {
		t.Fatalf("first offset = %d", first.Offset)
	}
	must_append_one(t, m, "ch", "other")

	earliest, removed, err := m.Trim(context.Background(), "ch", 2)
	if err != nil {
		t.Fatalf("Trim error = %v", err)
	}
	if earliest != 2 || removed != 1 {
		t.Fatalf("Trim = (%d, %d), want (2, 1)", earliest, removed)
	}

	// The trimmed token's key must be forgotten, so re-publishing claims a new
	// offset and is not reported as a duplicate.
	again := must_append(t, m, "ch", TokenInput{Payload: []byte("keyed-again"), IdempotencyKey: "k1"})[0]
	if again.Offset != 3 || again.Duplicate {
		t.Fatalf("re-published = %+v, want offset 3 not duplicate", again)
	}
}

func TestMemoryIdempotencyAfterTTLExpiry(t *testing.T) {
	m, clk := new_clock_store(t, MemoryConfig{SweepInterval: -1})
	must_create_channel(t, m, "ch", ChannelConfig{TTL: time.Hour})

	first := must_append(t, m, "ch", TokenInput{Payload: []byte("keyed"), IdempotencyKey: "k1"})[0]
	if first.Offset != 1 {
		t.Fatalf("first offset = %d", first.Offset)
	}

	clk.Advance(time.Hour)
	again := must_append(t, m, "ch", TokenInput{Payload: []byte("keyed-again"), IdempotencyKey: "k1"})[0]
	if again.Offset != 2 || again.Duplicate {
		t.Fatalf("after expiry = %+v, want offset 2 not duplicate", again)
	}
	tokens := must_read(t, m, "ch", 1, 10)
	require_offsets(t, tokens, 2)
	if string(tokens[0].Payload) != "keyed-again" {
		t.Fatalf("payload = %q", tokens[0].Payload)
	}
}

func TestMemoryIdempotencyKeyCap(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{MaxIdempotencyKeysPerChannel: 2})

	if got := must_append(t, m, "ch", TokenInput{IdempotencyKey: "k1"})[0]; got.Offset != 1 {
		t.Fatalf("k1 offset = %d", got.Offset)
	}
	if got := must_append(t, m, "ch", TokenInput{IdempotencyKey: "k2"})[0]; got.Offset != 2 {
		t.Fatalf("k2 offset = %d", got.Offset)
	}
	// k3 pushes k1 out of the cap.
	must_append(t, m, "ch", TokenInput{IdempotencyKey: "k3"})

	// k1 was forgotten: new offset, no duplicate.
	res := must_append(t, m, "ch", TokenInput{IdempotencyKey: "k1"})[0]
	if res.Offset != 4 || res.Duplicate {
		t.Fatalf("forgotten k1 = %+v, want offset 4 not duplicate", res)
	}
	// k3 is still remembered (newest), k2 was forgotten when k1 was re-added.
	if got := must_append(t, m, "ch", TokenInput{IdempotencyKey: "k3"})[0]; got.Offset != 3 || !got.Duplicate {
		t.Fatalf("k3 = %+v, want duplicate offset 3", got)
	}
	if got := must_append(t, m, "ch", TokenInput{IdempotencyKey: "k2"})[0]; got.Duplicate {
		t.Fatalf("k2 = %+v, want not duplicate (evicted)", got)
	}
}

func TestMemoryIdempotencyUnlimitedByDefault(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})

	const keys = 100
	for i := 0; i < keys; i++ {
		got := must_append(t, m, "ch", TokenInput{IdempotencyKey: fmt.Sprintf("key-%d", i)})[0]
		if got.Offset != uint64(i+1) || got.Duplicate {
			t.Fatalf("append %d = %+v", i, got)
		}
	}
	// With the default unlimited cap every key is still remembered.
	for i := 0; i < keys; i++ {
		got := must_append(t, m, "ch", TokenInput{IdempotencyKey: fmt.Sprintf("key-%d", i)})[0]
		if got.Offset != uint64(i+1) || !got.Duplicate {
			t.Fatalf("duplicate %d = %+v, want offset %d duplicate", i, got, i+1)
		}
	}
}

func TestMemoryIdempotencyIndependentPerChannel(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})

	a := must_append(t, m, "ch-a", TokenInput{IdempotencyKey: "same"})[0]
	b := must_append(t, m, "ch-b", TokenInput{IdempotencyKey: "same"})[0]
	if a.Duplicate || b.Duplicate || a.Offset != 1 || b.Offset != 1 {
		t.Fatalf("per-channel keys not independent: a=%+v b=%+v", a, b)
	}
}

func TestMemoryDuplicateAppendDoesNotWakeWatchers(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	must_append(t, m, "ch", TokenInput{IdempotencyKey: "k"})

	watch, err := m.Watch("ch")
	if err != nil {
		t.Fatalf("Watch error = %v", err)
	}
	res := must_append(t, m, "ch", TokenInput{IdempotencyKey: "k"})
	if !res[0].Duplicate {
		t.Fatalf("expected duplicate, got %+v", res[0])
	}
	// Append has returned, so the absence of a wakeup is deterministic.
	require_open(t, watch)

	must_append_one(t, m, "ch", "real")
	require_closed(t, watch)
}

// ---------------------------------------------------------------------------
// read
// ---------------------------------------------------------------------------

func TestMemoryRead(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	payloads := []string{"v1", "v2", "v3", "v4", "v5"}
	for _, p := range payloads {
		must_append_one(t, m, "ch", p)
	}

	cases := []struct {
		name string
		from uint64
		max  int
		want []uint64
	}{
		{name: "from earliest", from: 1, max: 2, want: []uint64{1, 2}},
		{name: "middle", from: 3, max: 2, want: []uint64{3, 4}},
		{name: "from zero clamps", from: 0, max: 10, want: []uint64{1, 2, 3, 4, 5}},
		{name: "clamp to available", from: 3, max: 100, want: []uint64{3, 4, 5}},
		{name: "past end", from: 6, max: 10, want: nil},
		{name: "from max uint64", from: math.MaxUint64, max: 10, want: nil},
		{name: "zero limit", from: 1, max: 0, want: nil},
		{name: "exact last", from: 5, max: 1, want: []uint64{5}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tokens := must_read(t, m, "ch", tc.from, tc.max)
			if len(tokens) != len(tc.want) {
				t.Fatalf("Read(from=%d, max=%d) = %v, want %v", tc.from, tc.max, token_offsets(tokens), tc.want)
			}
			for i := range tc.want {
				if tokens[i].Offset != tc.want[i] {
					t.Fatalf("Read(from=%d, max=%d) offsets = %v, want %v", tc.from, tc.max, token_offsets(tokens), tc.want)
				}
			}
		})
	}

	// Empty-but-existing channel returns an empty slice and nil error.
	must_ensure_channel(t, m, "empty", ChannelConfig{})
	tokens, err := m.Read(context.Background(), "empty", 1, 10)
	if err != nil {
		t.Fatalf("Read on empty channel error = %v", err)
	}
	if len(tokens) != 0 {
		t.Fatalf("Read on empty channel = %v, want empty", token_offsets(tokens))
	}

	// Invalid arguments and unknown channels.
	if _, err := m.Read(context.Background(), "ch", 1, -1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("negative limit error = %v, want ErrInvalidArgument", err)
	}
	if _, err := m.Read(context.Background(), "missing", 1, 10); !errors.Is(err, ErrChannelNotFound) {
		t.Fatalf("unknown channel error = %v, want ErrChannelNotFound", err)
	}
	if _, err := m.Read(context.Background(), "bad name", 1, 10); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("invalid channel error = %v, want ErrInvalidArgument", err)
	}
}

func TestMemoryReadAfterTrim(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	for i := 1; i <= 5; i++ {
		must_append_one(t, m, "ch", fmt.Sprintf("v%d", i))
	}
	if _, _, err := m.Trim(context.Background(), "ch", 3); err != nil {
		t.Fatalf("Trim error = %v", err)
	}

	tokens := must_read(t, m, "ch", 0, 10)
	require_offsets(t, tokens, 3, 4, 5)
	tokens = must_read(t, m, "ch", 1, 10)
	require_offsets(t, tokens, 3, 4, 5)
	tokens = must_read(t, m, "ch", 4, 1)
	require_offsets(t, tokens, 4)
}

func TestMemoryReadReturnsIndependentTokenStructs(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	must_append_one(t, m, "ch", "payload")

	tokens := must_read(t, m, "ch", 1, 10)
	tokens[0].Offset = 999
	tokens[0].Payload = nil
	tokens[0].Metadata = map[string]string{"mutated": "yes"}

	again := must_read(t, m, "ch", 1, 10)
	require_offsets(t, again, 1)
	if string(again[0].Payload) != "payload" {
		t.Fatalf("stored payload was affected by returned struct mutation: %q", again[0].Payload)
	}
}

// ---------------------------------------------------------------------------
// retention
// ---------------------------------------------------------------------------

func TestMemoryRetentionMaxMessages(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	must_create_channel(t, m, "ch", ChannelConfig{MaxMessages: 3})

	for i := 1; i <= 5; i++ {
		must_append_one(t, m, "ch", fmt.Sprintf("v%d", i))
	}
	info := must_info(t, m, "ch")
	if info.EarliestOffset != 3 || info.LatestOffset != 5 || info.Count != 3 {
		t.Fatalf("info = %+v, want earliest 3 latest 5 count 3", info)
	}
	require_offsets(t, must_read(t, m, "ch", 1, 100), 3, 4, 5)

	must_append(t, m, "ch", input("v6"), input("v7"))
	info = must_info(t, m, "ch")
	if info.EarliestOffset != 5 || info.LatestOffset != 7 || info.Count != 3 {
		t.Fatalf("info = %+v, want earliest 5 latest 7 count 3", info)
	}
	require_offsets(t, must_read(t, m, "ch", 1, 100), 5, 6, 7)
}

func TestMemoryRetentionBatchLargerThanMax(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	must_create_channel(t, m, "ch", ChannelConfig{MaxMessages: 2})

	must_append(t, m, "ch", input("a"), input("b"), input("c"), input("d"), input("e"))
	info := must_info(t, m, "ch")
	if info.EarliestOffset != 4 || info.LatestOffset != 5 || info.Count != 2 {
		t.Fatalf("info = %+v, want earliest 4 latest 5 count 2", info)
	}
	require_offsets(t, must_read(t, m, "ch", 0, 100), 4, 5)
}

func TestMemoryRetentionEvictsIdempotencyKeys(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	must_create_channel(t, m, "ch", ChannelConfig{MaxMessages: 1})

	if got := must_append(t, m, "ch", TokenInput{IdempotencyKey: "k"})[0]; got.Offset != 1 {
		t.Fatalf("offset = %d", got.Offset)
	}
	must_append_one(t, m, "ch", "evicts-keyed-token")
	// Offset 1 was dropped by retention, so its key is forgotten.
	again := must_append(t, m, "ch", TokenInput{IdempotencyKey: "k"})[0]
	if again.Offset != 3 || again.Duplicate {
		t.Fatalf("re-published = %+v, want offset 3 not duplicate", again)
	}
}

func TestMemoryLatestOffsetSurvivesEmptying(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	for i := 1; i <= 3; i++ {
		must_append_one(t, m, "ch", fmt.Sprintf("v%d", i))
	}
	if _, _, err := m.Trim(context.Background(), "ch", math.MaxUint64); err != nil {
		t.Fatalf("Trim error = %v", err)
	}
	info := must_info(t, m, "ch")
	if info.Count != 0 || info.EarliestOffset != 0 || info.LatestOffset != 3 {
		t.Fatalf("info after trim-all = %+v, want count 0 earliest 0 latest 3", info)
	}
	if off := must_append_one(t, m, "ch", "v4"); off != 4 {
		t.Fatalf("offset after trim-all = %d, want 4", off)
	}
}

// ---------------------------------------------------------------------------
// TTL
// ---------------------------------------------------------------------------

func TestMemoryTTLExpiryLazy(t *testing.T) {
	t.Run("whole window expires at ttl boundary", func(t *testing.T) {
		m, clk := new_clock_store(t, MemoryConfig{SweepInterval: -1})
		must_create_channel(t, m, "ch", ChannelConfig{TTL: time.Hour})
		must_append(t, m, "ch", input("a"), input("b"))

		clk.Advance(30 * time.Minute)
		require_offsets(t, must_read(t, m, "ch", 1, 10), 1, 2)

		// Age == TTL: the token's lifetime is over.
		clk.Advance(30 * time.Minute)
		if tokens := must_read(t, m, "ch", 1, 10); len(tokens) != 0 {
			t.Fatalf("Read after TTL = %v, want empty", token_offsets(tokens))
		}
		info := must_info(t, m, "ch")
		if info.Count != 0 || info.EarliestOffset != 0 || info.LatestOffset != 2 {
			t.Fatalf("info after TTL = %+v, want count 0 earliest 0 latest 2", info)
		}
		if off := must_append_one(t, m, "ch", "c"); off != 3 {
			t.Fatalf("offset after TTL expiry = %d, want 3", off)
		}
	})

	t.Run("per-token expiry", func(t *testing.T) {
		m, clk := new_clock_store(t, MemoryConfig{SweepInterval: -1})
		must_create_channel(t, m, "ch", ChannelConfig{TTL: 10 * time.Second})

		must_append_one(t, m, "ch", "old")
		clk.Advance(6 * time.Second)
		must_append_one(t, m, "ch", "new")
		clk.Advance(4*time.Second - time.Nanosecond)
		require_offsets(t, must_read(t, m, "ch", 1, 10), 1, 2)

		clk.Advance(time.Nanosecond)
		tokens := must_read(t, m, "ch", 1, 10)
		require_offsets(t, tokens, 2)
		if string(tokens[0].Payload) != "new" {
			t.Fatalf("payload = %q, want new", tokens[0].Payload)
		}
		info := must_info(t, m, "ch")
		if info.EarliestOffset != 2 || info.LatestOffset != 2 || info.Count != 1 {
			t.Fatalf("info = %+v, want earliest 2 latest 2 count 1", info)
		}
	})

	t.Run("zero ttl never expires", func(t *testing.T) {
		m, clk := new_clock_store(t, MemoryConfig{SweepInterval: -1})
		must_create_channel(t, m, "ch", ChannelConfig{})
		must_append_one(t, m, "ch", "forever")
		clk.Advance(1000 * time.Hour)
		require_offsets(t, must_read(t, m, "ch", 1, 10), 1)
	})

	t.Run("info and list purge lazily", func(t *testing.T) {
		m, clk := new_clock_store(t, MemoryConfig{SweepInterval: -1})
		must_create_channel(t, m, "ch", ChannelConfig{TTL: time.Minute})
		must_append(t, m, "ch", input("a"), input("b"))
		clk.Advance(time.Minute)

		if info := must_info(t, m, "ch"); info.Count != 0 {
			t.Fatalf("Info count = %d, want 0", info.Count)
		}
		list, err := m.List(context.Background())
		if err != nil {
			t.Fatalf("List error = %v", err)
		}
		if len(list) != 1 || list[0].Count != 0 {
			t.Fatalf("List = %+v, want one channel with count 0", list)
		}
	})
}

// ---------------------------------------------------------------------------
// watch
// ---------------------------------------------------------------------------

func TestMemoryWatch(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})

	if _, err := m.Watch("missing"); !errors.Is(err, ErrChannelNotFound) {
		t.Fatalf("Watch unknown error = %v, want ErrChannelNotFound", err)
	}
	if _, err := m.Watch("bad name"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Watch invalid name error = %v, want ErrInvalidArgument", err)
	}

	must_ensure_channel(t, m, "ch", ChannelConfig{})
	first, err := m.Watch("ch")
	if err != nil {
		t.Fatalf("Watch error = %v", err)
	}
	require_open(t, first)

	must_append_one(t, m, "ch", "wake-1")
	require_closed(t, first)

	// The channel is replaced after every append, so a second registration
	// waits for the next append.
	second, err := m.Watch("ch")
	if err != nil {
		t.Fatalf("Watch error = %v", err)
	}
	if second == first {
		t.Fatal("Watch returned the previous broadcast channel; want a fresh one")
	}
	require_open(t, second)

	// Appending to a different channel must not wake this waiter.
	must_ensure_channel(t, m, "other", ChannelConfig{})
	must_append_one(t, m, "other", "unrelated")
	require_open(t, second)

	must_append_one(t, m, "ch", "wake-2")
	require_closed(t, second)

	if err := m.Close(); err != nil {
		t.Fatalf("Close error = %v", err)
	}
	if _, err := m.Watch("ch"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Watch after Close error = %v, want ErrClosed", err)
	}
}

func TestMemoryWatchFromAutoCreatedChannel(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})

	// Appending auto-creates the channel; Watch must then work.
	must_append_one(t, m, "auto", "seed")
	watch, err := m.Watch("auto")
	if err != nil {
		t.Fatalf("Watch error = %v", err)
	}
	require_open(t, watch)
	must_append_one(t, m, "auto", "next")
	require_closed(t, watch)
}

// ---------------------------------------------------------------------------
// ack
// ---------------------------------------------------------------------------

func TestMemoryAck(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	ctx := context.Background()

	if _, err := m.Ack(ctx, "missing", "c1", 1); !errors.Is(err, ErrChannelNotFound) {
		t.Fatalf("Ack unknown channel error = %v, want ErrChannelNotFound", err)
	}
	must_ensure_channel(t, m, "ch", ChannelConfig{})

	// Acknowledgement is allowed ahead of the log (a consumer may ACK offsets
	// from a previous server process) and is monotonic.
	if got, err := m.Ack(ctx, "ch", "c1", 5); err != nil || got != 5 {
		t.Fatalf("Ack(5) = (%d, %v), want (5, nil)", got, err)
	}
	if got, err := m.Ack(ctx, "ch", "c1", 3); err != nil || got != 5 {
		t.Fatalf("Ack(3) = (%d, %v), want (5, nil)", got, err)
	}
	if got, err := m.Ack(ctx, "ch", "c1", 9); err != nil || got != 9 {
		t.Fatalf("Ack(9) = (%d, %v), want (9, nil)", got, err)
	}
	if got, err := m.Ack(ctx, "ch", "c2", 2); err != nil || got != 2 {
		t.Fatalf("Ack c2 = (%d, %v), want (2, nil)", got, err)
	}

	if got, ok, err := m.AckedOffset(ctx, "ch", "c1"); err != nil || !ok || got != 9 {
		t.Fatalf("AckedOffset(c1) = (%d, %v, %v), want (9, true, nil)", got, ok, err)
	}
	if got, ok, err := m.AckedOffset(ctx, "ch", "c2"); err != nil || !ok || got != 2 {
		t.Fatalf("AckedOffset(c2) = (%d, %v, %v), want (2, true, nil)", got, ok, err)
	}
	if got, ok, err := m.AckedOffset(ctx, "ch", "unknown"); err != nil || ok || got != 0 {
		t.Fatalf("AckedOffset(unknown) = (%d, %v, %v), want (0, false, nil)", got, ok, err)
	}
	if got, ok, err := m.AckedOffset(ctx, "missing", "c1"); err != nil || ok || got != 0 {
		t.Fatalf("AckedOffset(unknown channel) = (%d, %v, %v), want (0, false, nil)", got, ok, err)
	}

	info := must_info(t, m, "ch")
	if info.ConsumerCount != 2 {
		t.Fatalf("ConsumerCount = %d, want 2", info.ConsumerCount)
	}

	// Validation.
	invalidConsumers := []string{"", "-bad", "@bad", "has space", "ünicode", strings.Repeat("a", MaxConsumerIDLen+1)}
	for _, consumer := range invalidConsumers {
		if _, err := m.Ack(ctx, "ch", consumer, 1); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("Ack invalid consumer %q error = %v, want ErrInvalidArgument", consumer, err)
		}
		if _, _, err := m.AckedOffset(ctx, "ch", consumer); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("AckedOffset invalid consumer %q error = %v, want ErrInvalidArgument", consumer, err)
		}
	}
	if _, err := m.Ack(ctx, "ch", "c1", 0); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Ack offset 0 error = %v, want ErrInvalidArgument", err)
	}
	if _, err := m.Ack(ctx, "bad name", "c1", 1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Ack invalid channel error = %v, want ErrInvalidArgument", err)
	}
}

func TestMemoryAckConsumerCap(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{MaxConsumersPerChannel: 2})
	ctx := context.Background()
	must_ensure_channel(t, m, "ch", ChannelConfig{})

	for _, consumer := range []string{"a", "b", "c"} {
		if _, err := m.Ack(ctx, "ch", consumer, 1); err != nil {
			t.Fatalf("Ack(%s) error = %v", consumer, err)
		}
	}
	// Insertion-order eviction: "a" is the oldest and was dropped.
	if _, ok, err := m.AckedOffset(ctx, "ch", "a"); err != nil || ok {
		t.Fatalf("AckedOffset(a) = (_, %v, %v), want ok=false nil", ok, err)
	}
	if got, ok, err := m.AckedOffset(ctx, "ch", "b"); err != nil || !ok || got != 1 {
		t.Fatalf("AckedOffset(b) = (%d, %v, %v), want (1, true, nil)", got, ok, err)
	}
	if got, ok, err := m.AckedOffset(ctx, "ch", "c"); err != nil || !ok || got != 1 {
		t.Fatalf("AckedOffset(c) = (%d, %v, %v), want (1, true, nil)", got, ok, err)
	}
	if info := must_info(t, m, "ch"); info.ConsumerCount != 2 {
		t.Fatalf("ConsumerCount = %d, want 2", info.ConsumerCount)
	}
}

// ---------------------------------------------------------------------------
// trim
// ---------------------------------------------------------------------------

func TestMemoryTrim(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	ctx := context.Background()
	must_create_channel(t, m, "ch", ChannelConfig{})
	for i := 1; i <= 5; i++ {
		must_append_one(t, m, "ch", fmt.Sprintf("v%d", i))
	}

	cases := []struct {
		before     uint64
		wantEarl   uint64
		wantRemove int
	}{
		{before: 0, wantEarl: 1, wantRemove: 0},
		{before: 1, wantEarl: 1, wantRemove: 0},
		{before: 3, wantEarl: 3, wantRemove: 2},
		{before: 4, wantEarl: 4, wantRemove: 1},
	}
	for _, tc := range cases {
		earliest, removed, err := m.Trim(ctx, "ch", tc.before)
		if err != nil {
			t.Fatalf("Trim(%d) error = %v", tc.before, err)
		}
		if earliest != tc.wantEarl || removed != tc.wantRemove {
			t.Fatalf("Trim(%d) = (%d, %d), want (%d, %d)", tc.before, earliest, removed, tc.wantEarl, tc.wantRemove)
		}
	}
	require_offsets(t, must_read(t, m, "ch", 0, 100), 4, 5)
	info := must_info(t, m, "ch")
	if info.LatestOffset != 5 {
		t.Fatalf("LatestOffset = %d, want 5 preserved", info.LatestOffset)
	}

	// Clamped trim-all keeps LatestOffset and reports the empty channel.
	earliest, removed, err := m.Trim(ctx, "ch", math.MaxUint64)
	if err != nil {
		t.Fatalf("Trim(trim all) error = %v", err)
	}
	if earliest != 0 || removed != 2 {
		t.Fatalf("Trim(trim all) = (%d, %d), want (0, 2)", earliest, removed)
	}
	if info := must_info(t, m, "ch"); info.LatestOffset != 5 || info.Count != 0 {
		t.Fatalf("info after trim-all = %+v, want latest 5 count 0", info)
	}
	if off := must_append_one(t, m, "ch", "v6"); off != 6 {
		t.Fatalf("offset after trim-all = %d, want 6", off)
	}

	// Trimming an empty channel is a no-op.
	must_ensure_channel(t, m, "empty", ChannelConfig{})
	if earliest, removed, err := m.Trim(ctx, "empty", 100); err != nil || earliest != 0 || removed != 0 {
		t.Fatalf("Trim(empty) = (%d, %d, %v), want (0, 0, nil)", earliest, removed, err)
	}

	if _, _, err := m.Trim(ctx, "missing", 1); !errors.Is(err, ErrChannelNotFound) {
		t.Fatalf("Trim unknown error = %v, want ErrChannelNotFound", err)
	}
	if _, _, err := m.Trim(ctx, "bad name", 1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Trim invalid name error = %v, want ErrInvalidArgument", err)
	}
}

// ---------------------------------------------------------------------------
// info / list / create / ensure
// ---------------------------------------------------------------------------

func TestMemoryInfoAndList(t *testing.T) {
	m, clk := new_clock_store(t, MemoryConfig{})
	ctx := context.Background()

	list, err := m.List(ctx)
	if err != nil {
		t.Fatalf("List error = %v", err)
	}
	if len(list) != 0 {
		t.Fatalf("List on empty store = %+v, want empty", list)
	}

	created := must_create_channel(t, m, "zulu", ChannelConfig{MaxMessages: 5, TTL: time.Hour})
	if created.Name != "zulu" || created.Config != (ChannelConfig{MaxMessages: 5, TTL: time.Hour}) {
		t.Fatalf("created = %+v", created)
	}
	if !created.CreatedAt.Equal(clk.Now()) {
		t.Fatalf("CreatedAt = %v, want %v", created.CreatedAt, clk.Now())
	}

	must_ensure_channel(t, m, "alpha", ChannelConfig{})
	clk.Advance(10 * time.Minute)
	must_append(t, m, "mike", input("a"), input("b"))

	list, err = m.List(ctx)
	if err != nil {
		t.Fatalf("List error = %v", err)
	}
	names := make([]string, len(list))
	for i, info := range list {
		names[i] = info.Name
	}
	if want := []string{"alpha", "mike", "zulu"}; !sort.StringsAreSorted(names) || fmt.Sprint(names) != fmt.Sprint(want) {
		t.Fatalf("List names = %v, want sorted %v", names, want)
	}

	mike := must_info(t, m, "mike")
	if mike.EarliestOffset != 1 || mike.LatestOffset != 2 || mike.Count != 2 {
		t.Fatalf("mike info = %+v", mike)
	}
	if !mike.CreatedAt.Equal(testClockStart.Add(10 * time.Minute)) {
		t.Fatalf("mike CreatedAt = %v, want auto-create time", mike.CreatedAt)
	}

	if _, err := m.Ack(ctx, "mike", "c1", 1); err != nil {
		t.Fatalf("Ack error = %v", err)
	}
	if _, err := m.Ack(ctx, "mike", "c2", 1); err != nil {
		t.Fatalf("Ack error = %v", err)
	}
	if info := must_info(t, m, "mike"); info.ConsumerCount != 2 {
		t.Fatalf("ConsumerCount = %d, want 2", info.ConsumerCount)
	}

	// EnsureChannel returns the existing channel untouched.
	ensured := must_ensure_channel(t, m, "zulu", ChannelConfig{MaxMessages: 1})
	if ensured.Config != (ChannelConfig{MaxMessages: 5, TTL: time.Hour}) {
		t.Fatalf("EnsureChannel overwrote config: %+v", ensured.Config)
	}
	if !ensured.CreatedAt.Equal(created.CreatedAt) {
		t.Fatalf("EnsureChannel changed CreatedAt: %v vs %v", ensured.CreatedAt, created.CreatedAt)
	}
	if _, err := m.CreateChannel(ctx, "zulu", ChannelConfig{}); !errors.Is(err, ErrChannelExists) {
		t.Fatalf("CreateChannel duplicate error = %v, want ErrChannelExists", err)
	}

	if _, err := m.Info(ctx, "missing"); !errors.Is(err, ErrChannelNotFound) {
		t.Fatalf("Info unknown error = %v, want ErrChannelNotFound", err)
	}
	if _, err := m.Info(ctx, "bad name"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Info invalid name error = %v, want ErrInvalidArgument", err)
	}
}

func TestMemoryAutoCreateUsesDefaultConfig(t *testing.T) {
	defaults := ChannelConfig{MaxMessages: 2, TTL: time.Hour}
	m, _ := new_clock_store(t, MemoryConfig{DefaultChannelConfig: defaults})

	must_append(t, m, "auto", input("a"), input("b"), input("c"))
	info := must_info(t, m, "auto")
	if info.Config != defaults {
		t.Fatalf("auto-created config = %+v, want %+v", info.Config, defaults)
	}
	if info.EarliestOffset != 2 || info.LatestOffset != 3 || info.Count != 2 {
		t.Fatalf("auto-created info = %+v, want earliest 2 latest 3 count 2", info)
	}

	// EnsureChannel with an explicit config on an unknown channel uses it.
	ensured := must_ensure_channel(t, m, "explicit", ChannelConfig{MaxMessages: 1})
	if ensured.Config != (ChannelConfig{MaxMessages: 1}) {
		t.Fatalf("ensured config = %+v", ensured.Config)
	}
}

func TestNewMemoryNormalizesInvalidConfig(t *testing.T) {
	m := new_test_store(t, MemoryConfig{
		DefaultChannelConfig:         ChannelConfig{MaxMessages: -1, TTL: -time.Second},
		MaxIdempotencyKeysPerChannel: -1,
		MaxConsumersPerChannel:       -1,
	})

	// Negative default retention is normalised to unlimited: all three tokens
	// are retained.
	must_append(t, m, "ch", input("a"), input("b"), input("c"))
	info := must_info(t, m, "ch")
	if info.Config != (ChannelConfig{}) || info.Count != 3 || info.LatestOffset != 3 {
		t.Fatalf("info = %+v, want unlimited config and 3 retained tokens", info)
	}

	// Negative caps are normalised to unlimited.
	for i := 0; i < 10; i++ {
		if _, err := m.Ack(context.Background(), "ch", fmt.Sprintf("c%d", i), 1); err != nil {
			t.Fatalf("Ack error = %v", err)
		}
	}
	if info := must_info(t, m, "ch"); info.ConsumerCount != 10 {
		t.Fatalf("ConsumerCount = %d, want 10", info.ConsumerCount)
	}
}

// ---------------------------------------------------------------------------
// ownership / copy semantics
// ---------------------------------------------------------------------------

func TestMemoryPayloadCopyIsolation(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})

	payload := []byte("hello")
	metadata := map[string]string{"key": "value"}
	must_append(t, m, "ch", TokenInput{Payload: payload, Metadata: metadata})

	payload[0] = 'j'
	metadata["key"] = "mutated"
	metadata["extra"] = "added"

	tokens := must_read(t, m, "ch", 1, 10)
	if got := string(tokens[0].Payload); got != "hello" {
		t.Fatalf("stored payload = %q, want hello", got)
	}
	if tokens[0].Metadata["key"] != "value" || len(tokens[0].Metadata) != 1 {
		t.Fatalf("stored metadata = %v, want original", tokens[0].Metadata)
	}

	// Two inputs sharing one buffer must be stored independently of later
	// mutations of that buffer.
	shared := []byte("aaa")
	must_append(t, m, "shared", TokenInput{Payload: shared}, TokenInput{Payload: shared})
	shared[0] = 'z'
	tokens = must_read(t, m, "shared", 1, 10)
	for i, tok := range tokens {
		if string(tok.Payload) != "aaa" {
			t.Fatalf("token %d payload = %q, want aaa", i, tok.Payload)
		}
	}

	// Nil payload/metadata stay nil; empty non-nil payload stays empty.
	must_append(t, m, "nil", TokenInput{})
	tokens = must_read(t, m, "nil", 1, 10)
	if tokens[0].Payload != nil || tokens[0].Metadata != nil || tokens[0].IdempotencyKey != "" {
		t.Fatalf("empty token = %+v, want nil payload/metadata", tokens[0])
	}
	if tokens[0].PublishedAt.IsZero() {
		t.Fatal("empty token has zero PublishedAt")
	}
}

// ---------------------------------------------------------------------------
// concurrency
// ---------------------------------------------------------------------------

func TestMemoryConcurrentAppenders(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	ctx := context.Background()

	const producers = 8
	const perProducer = 100
	const total = producers * perProducer

	offsets := make([]uint64, 0, total)
	var offsetsMu sync.Mutex
	errs := make(chan error, producers)

	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < perProducer; i++ {
				res, err := m.Append(ctx, "hot", []TokenInput{{Payload: []byte(fmt.Sprintf("%d-%d", p, i))}})
				if err != nil {
					errs <- fmt.Errorf("producer %d append %d: %w", p, i, err)
					return
				}
				offsetsMu.Lock()
				offsets = append(offsets, res[0].Offset)
				offsetsMu.Unlock()
			}
		}(p)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent append failed: %v", err)
	}

	if len(offsets) != total {
		t.Fatalf("collected %d offsets, want %d", len(offsets), total)
	}
	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
	for i, off := range offsets {
		if want := uint64(i + 1); off != want {
			t.Fatalf("offsets[%d] = %d, want %d (duplicate or gap)", i, off, want)
		}
	}

	info := must_info(t, m, "hot")
	if info.EarliestOffset != 1 || info.LatestOffset != total || info.Count != total {
		t.Fatalf("info = %+v, want earliest 1 latest %d count %d", info, total, total)
	}
	tokens := must_read(t, m, "hot", 1, total+100)
	if len(tokens) != total {
		t.Fatalf("Read returned %d tokens, want %d", len(tokens), total)
	}
	for i, tok := range tokens {
		if want := uint64(i + 1); tok.Offset != want {
			t.Fatalf("token %d offset = %d, want %d", i, tok.Offset, want)
		}
	}
}

func TestMemoryConcurrentMixedOperations(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	ctx := context.Background()
	must_ensure_channel(t, m, "mixed", ChannelConfig{})

	var appended atomic.Int64
	var wg sync.WaitGroup

	// Producers.
	for p := 0; p < 3; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if _, err := m.Append(ctx, "mixed", []TokenInput{
					{Payload: []byte(fmt.Sprintf("%d-%d", p, i))},
					{Payload: []byte("x"), IdempotencyKey: fmt.Sprintf("key-%d-%d", p, i)},
				}); err != nil {
					t.Errorf("Append error: %v", err)
					return
				}
				appended.Add(2)
			}
		}(p)
	}

	// Readers.
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				if _, err := m.Read(ctx, "mixed", 0, 50); err != nil {
					t.Errorf("Read error: %v", err)
					return
				}
			}
		}()
	}

	// Metadata readers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			if _, err := m.Info(ctx, "mixed"); err != nil {
				t.Errorf("Info error: %v", err)
				return
			}
			if _, err := m.List(ctx); err != nil {
				t.Errorf("List error: %v", err)
				return
			}
		}
	}()

	// Ackers and trimmers.
	for a := 0; a < 2; a++ {
		wg.Add(1)
		go func(a int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if _, err := m.Ack(ctx, "mixed", fmt.Sprintf("consumer-%d", a), uint64(i+1)); err != nil {
					t.Errorf("Ack error: %v", err)
					return
				}
			}
		}(a)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			if _, _, err := m.Trim(ctx, "mixed", uint64(i)); err != nil {
				t.Errorf("Trim error: %v", err)
				return
			}
		}
	}()

	// Watchers that re-register after each wakeup.
	done := make(chan struct{})
	watchWg := sync.WaitGroup{}
	watchWg.Add(1)
	go func() {
		defer watchWg.Done()
		for {
			watch, err := m.Watch("mixed")
			if err != nil {
				t.Errorf("Watch error: %v", err)
				return
			}
			select {
			case <-watch:
			case <-done:
				return
			}
		}
	}()

	wg.Wait()
	close(done)
	watchWg.Wait()

	info := must_info(t, m, "mixed")
	if info.LatestOffset != uint64(appended.Load()) {
		t.Fatalf("LatestOffset = %d, want %d", info.LatestOffset, appended.Load())
	}
	if info.Count > int(appended.Load()) {
		t.Fatalf("Count = %d, want <= %d", info.Count, appended.Load())
	}
	if info.Count > 0 && info.EarliestOffset+uint64(info.Count)-1 != info.LatestOffset {
		t.Fatalf("retained window not contiguous: %+v", info)
	}
}

// ---------------------------------------------------------------------------
// close / context
// ---------------------------------------------------------------------------

func TestMemoryClose(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	ctx := context.Background()
	must_append_one(t, m, "ch", "seed")
	if _, err := m.Watch("ch"); err != nil {
		t.Fatalf("Watch error = %v", err)
	}

	if err := m.Close(); err != nil {
		t.Fatalf("Close error = %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("second Close error = %v", err)
	}

	type errorCall struct {
		name string
		err  error
	}
	calls := []errorCall{
		{"CreateChannel", second_err(m.CreateChannel(ctx, "x", ChannelConfig{}))},
		{"EnsureChannel", second_err(m.EnsureChannel(ctx, "x", ChannelConfig{}))},
		{"Append", second_err(m.Append(ctx, "x", []TokenInput{input("x")}))},
		{"Read", second_err(m.Read(ctx, "ch", 1, 10))},
		{"Info", second_err(m.Info(ctx, "ch"))},
		{"List", second_err(m.List(ctx))},
		{"Watch", second_err(m.Watch("ch"))},
		{"Ack", second_err(m.Ack(ctx, "ch", "c1", 1))},
		{"AckedOffset", third_err(m.AckedOffset(ctx, "ch", "c1"))},
		{"Trim", third_err(m.Trim(ctx, "ch", 1))},
	}
	for _, call := range calls {
		if !errors.Is(call.err, ErrClosed) {
			t.Fatalf("%s after Close error = %v, want ErrClosed", call.name, call.err)
		}
	}

	// ErrClosed wins over context cancellation after Close.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := m.Read(canceled, "ch", 1, 10); !errors.Is(err, ErrClosed) {
		t.Fatalf("Read after Close with canceled context = %v, want ErrClosed", err)
	}
}

// second_err discards a first return value, keeping the error.
func second_err[T any](_ T, err error) error {
	return err
}

// third_err discards the first two return values, keeping the error.
func third_err[T, U any](_ T, _ U, err error) error {
	return err
}

func TestMemoryCloseConcurrent(t *testing.T) {
	m := new_test_store(t, MemoryConfig{})
	ctx := context.Background()
	must_append_one(t, m, "ch", "seed")

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			for j := 0; j < 200; j++ {
				if _, err := m.Append(ctx, "ch", []TokenInput{{Payload: []byte("x")}}); err != nil && !errors.Is(err, ErrClosed) {
					t.Errorf("Append error = %v, want nil or ErrClosed", err)
				}
				if _, err := m.Read(ctx, "ch", 0, 10); err != nil && !errors.Is(err, ErrClosed) {
					t.Errorf("Read error = %v, want nil or ErrClosed", err)
				}
				if _, err := m.Info(ctx, "ch"); err != nil && !errors.Is(err, ErrClosed) {
					t.Errorf("Info error = %v, want nil or ErrClosed", err)
				}
				if _, err := m.Watch("ch"); err != nil && !errors.Is(err, ErrClosed) {
					t.Errorf("Watch error = %v, want nil or ErrClosed", err)
				}
			}
		}(i)
	}
	close(start)
	// Race Close against the in-flight operations; it must not deadlock or
	// corrupt state, and all operations must stay race-free.
	if err := m.Close(); err != nil {
		t.Fatalf("Close error = %v", err)
	}
	wg.Wait()
}

func TestMemoryContextCancellation(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	must_ensure_channel(t, m, "ch", ChannelConfig{})
	must_append_one(t, m, "ch", "seed")

	type errorCall struct {
		name string
		err  error
	}
	calls := []errorCall{
		{"CreateChannel", second_err(m.CreateChannel(ctx, "x", ChannelConfig{}))},
		{"EnsureChannel", second_err(m.EnsureChannel(ctx, "ch", ChannelConfig{}))},
		{"Append", second_err(m.Append(ctx, "ch", []TokenInput{input("x")}))},
		{"Read", second_err(m.Read(ctx, "ch", 1, 10))},
		{"Info", second_err(m.Info(ctx, "ch"))},
		{"List", second_err(m.List(ctx))},
		{"Ack", second_err(m.Ack(ctx, "ch", "c1", 1))},
		{"AckedOffset", third_err(m.AckedOffset(ctx, "ch", "c1"))},
		{"Trim", third_err(m.Trim(ctx, "ch", 1))},
	}
	for _, call := range calls {
		if !errors.Is(call.err, context.Canceled) {
			t.Fatalf("%s with canceled context error = %v, want context.Canceled", call.name, call.err)
		}
	}

	// A live context works normally.
	if got, err := m.Ack(context.Background(), "ch", "c1", 1); err != nil || got != 1 {
		t.Fatalf("Ack with live context = (%d, %v)", got, err)
	}
}

// ---------------------------------------------------------------------------
// validation
// ---------------------------------------------------------------------------

func TestMemoryValidation(t *testing.T) {
	m, _ := new_clock_store(t, MemoryConfig{})
	ctx := context.Background()
	must_ensure_channel(t, m, "ch", ChannelConfig{})

	invalidNames := []string{"", "bad name", "-leading-dash", "bad!", "ünicode", strings.Repeat("a", MaxChannelNameLen+1)}
	for _, name := range invalidNames {
		if _, err := m.CreateChannel(ctx, name, ChannelConfig{}); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("CreateChannel(%q) error = %v, want ErrInvalidArgument", name, err)
		}
		if _, err := m.EnsureChannel(ctx, name, ChannelConfig{}); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("EnsureChannel(%q) error = %v, want ErrInvalidArgument", name, err)
		}
		if _, err := m.Append(ctx, name, nil); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("Append(%q) error = %v, want ErrInvalidArgument", name, err)
		}
		if _, err := m.Info(ctx, name); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("Info(%q) error = %v, want ErrInvalidArgument", name, err)
		}
		if _, err := m.Read(ctx, name, 1, 10); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("Read(%q) error = %v, want ErrInvalidArgument", name, err)
		}
		if _, err := m.Watch(name); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("Watch(%q) error = %v, want ErrInvalidArgument", name, err)
		}
		if _, _, err := m.AckedOffset(ctx, name, "c1"); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("AckedOffset(%q) error = %v, want ErrInvalidArgument", name, err)
		}
	}

	if _, err := m.CreateChannel(ctx, "new", ChannelConfig{MaxMessages: -1}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("negative MaxMessages error = %v, want ErrInvalidArgument", err)
	}
	if _, err := m.CreateChannel(ctx, "new", ChannelConfig{TTL: -time.Second}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("negative TTL error = %v, want ErrInvalidArgument", err)
	}
	if _, err := m.EnsureChannel(ctx, "new", ChannelConfig{MaxMessages: -1}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("EnsureChannel negative MaxMessages error = %v, want ErrInvalidArgument", err)
	}
	if _, err := m.Read(ctx, "ch", 1, -5); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("negative read limit error = %v, want ErrInvalidArgument", err)
	}
}

// ---------------------------------------------------------------------------
// sweeper
// ---------------------------------------------------------------------------

func TestMemorySweeper(t *testing.T) {
	t.Run("explicit interval expires tokens in the background", func(t *testing.T) {
		m := new_test_store(t, MemoryConfig{SweepInterval: 5 * time.Millisecond})
		ctx := context.Background()
		must_create_channel(t, m, "ch", ChannelConfig{TTL: 20 * time.Millisecond})
		must_append(t, m, "ch", input("a"), input("b"))

		eventually(t, 3*time.Second, func() bool {
			info, err := m.Info(ctx, "ch")
			return err == nil && info.Count == 0 && info.LatestOffset == 2
		})
	})

	t.Run("auto interval expires tokens in the background", func(t *testing.T) {
		m := new_test_store(t, MemoryConfig{})
		ctx := context.Background()
		must_create_channel(t, m, "ch", ChannelConfig{TTL: 20 * time.Millisecond})
		must_append_one(t, m, "ch", "a")

		eventually(t, 3*time.Second, func() bool {
			info, err := m.Info(ctx, "ch")
			return err == nil && info.Count == 0 && info.LatestOffset == 1
		})
	})

	t.Run("only starts for TTL channels", func(t *testing.T) {
		m := new_test_store(t, MemoryConfig{SweepInterval: time.Second})

		m.mu.RLock()
		started := m.sweeperStarted
		m.mu.RUnlock()
		if started {
			t.Fatal("sweeper started before any TTL channel exists")
		}

		must_append_one(t, m, "forever", "a")
		m.mu.RLock()
		started = m.sweeperStarted
		m.mu.RUnlock()
		if started {
			t.Fatal("sweeper started for a channel without TTL")
		}

		must_create_channel(t, m, "ttl", ChannelConfig{TTL: time.Hour})
		m.mu.RLock()
		started = m.sweeperStarted
		stopClosed := is_closed(m.stop)
		m.mu.RUnlock()
		if !started {
			t.Fatal("sweeper did not start for a TTL channel")
		}
		if stopClosed {
			t.Fatal("sweeper stop channel closed while store open")
		}

		if err := m.Close(); err != nil {
			t.Fatalf("Close error = %v", err)
		}
		m.mu.RLock()
		stopClosed = is_closed(m.stop)
		m.mu.RUnlock()
		if !stopClosed {
			t.Fatal("Close did not stop the sweeper")
		}
	})

	t.Run("negative interval disables the sweeper", func(t *testing.T) {
		m := new_test_store(t, MemoryConfig{SweepInterval: -1})
		must_create_channel(t, m, "ttl", ChannelConfig{TTL: time.Hour})

		m.mu.RLock()
		started := m.sweeperStarted
		m.mu.RUnlock()
		if started {
			t.Fatal("sweeper started despite negative SweepInterval")
		}
	})
}

func is_closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestMemoryClearChannel(t *testing.T) {
	ctx := context.Background()

	t.Run("drops tokens keys and acks but keeps latest offset", func(t *testing.T) {
		m := NewMemory(MemoryConfig{})
		defer m.Close()

		if _, err := m.Append(ctx, "ch", []TokenInput{
			{Payload: []byte("a")},
			{Payload: []byte("b"), IdempotencyKey: "k2"},
			{Payload: []byte("c")},
		}); err != nil {
			t.Fatalf("Append: %v", err)
		}
		if _, err := m.Ack(ctx, "ch", "consumer-1", 2); err != nil {
			t.Fatalf("Ack: %v", err)
		}

		result, err := m.ClearChannel(ctx, "ch")
		if err != nil {
			t.Fatalf("ClearChannel: %v", err)
		}
		if result.Cleared != 3 || result.LatestOffset != 3 {
			t.Fatalf("ClearChannel = %+v, want cleared 3 latest 3", result)
		}

		info, err := m.Info(ctx, "ch")
		if err != nil {
			t.Fatalf("Info: %v", err)
		}
		if info.EarliestOffset != 0 || info.LatestOffset != 3 || info.Count != 0 || info.ConsumerCount != 0 {
			t.Fatalf("Info = %+v, want empty with latest 3", info)
		}
		if tokens, err := m.Read(ctx, "ch", 1, 10); err != nil {
			t.Fatalf("Read: %v", err)
		} else if len(tokens) != 0 {
			t.Fatalf("Read after clear = %d tokens, want 0", len(tokens))
		}
		if _, ok, err := m.AckedOffset(ctx, "ch", "consumer-1"); err != nil {
			t.Fatalf("AckedOffset: %v", err)
		} else if ok {
			t.Fatal("AckedOffset survived ClearChannel")
		}

		// Idempotency keys are forgotten: the same key appends a new token.
		results, err := m.Append(ctx, "ch", []TokenInput{{Payload: []byte("b-again"), IdempotencyKey: "k2"}})
		if err != nil {
			t.Fatalf("Append after clear: %v", err)
		}
		if results[0].Offset != 4 || results[0].Duplicate {
			t.Fatalf("Append after clear = %+v, want offset 4 duplicate false", results[0])
		}

		// Clearing again drops the new token; clearing an empty channel is a no-op.
		if result, err = m.ClearChannel(ctx, "ch"); err != nil || result.Cleared != 1 || result.LatestOffset != 4 {
			t.Fatalf("second ClearChannel = %+v, %v", result, err)
		}
		if result, err = m.ClearChannel(ctx, "ch"); err != nil || result.Cleared != 0 || result.LatestOffset != 4 {
			t.Fatalf("third ClearChannel = %+v, %v", result, err)
		}
	})

	t.Run("expired tokens are flushed but not counted", func(t *testing.T) {
		now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		m := NewMemory(MemoryConfig{
			DefaultChannelConfig: ChannelConfig{TTL: time.Minute},
			SweepInterval:        -1, // deterministic: expiry only via lazy purge
			Clock:                func() time.Time { return now },
		})
		defer m.Close()

		if _, err := m.Append(ctx, "ch", []TokenInput{
			{Payload: []byte("a")},
			{Payload: []byte("b")},
			{Payload: []byte("c")},
		}); err != nil {
			t.Fatalf("Append: %v", err)
		}
		now = now.Add(2 * time.Minute)
		result, err := m.ClearChannel(ctx, "ch")
		if err != nil {
			t.Fatalf("ClearChannel: %v", err)
		}
		if result.Cleared != 0 || result.LatestOffset != 3 {
			t.Fatalf("ClearChannel = %+v, want cleared 0 latest 3", result)
		}
	})

	t.Run("validation and unknown channels", func(t *testing.T) {
		m := NewMemory(MemoryConfig{})
		defer m.Close()

		if _, err := m.ClearChannel(ctx, "never-created"); !errors.Is(err, ErrChannelNotFound) {
			t.Fatalf("ClearChannel unknown = %v, want ErrChannelNotFound", err)
		}
		if _, err := m.ClearChannel(ctx, "bad channel"); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("ClearChannel invalid name = %v, want ErrInvalidArgument", err)
		}
	})

	t.Run("closed store", func(t *testing.T) {
		m := NewMemory(MemoryConfig{})
		if _, err := m.Append(ctx, "ch", []TokenInput{{Payload: []byte("a")}}); err != nil {
			t.Fatalf("Append: %v", err)
		}
		if err := m.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, err := m.ClearChannel(ctx, "ch"); !errors.Is(err, ErrClosed) {
			t.Fatalf("ClearChannel after Close = %v, want ErrClosed", err)
		}
	})
}

func TestMemoryResetChannel(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	m := NewMemory(MemoryConfig{
		SweepInterval: -1,
		Clock:         func() time.Time { return now },
	})
	defer m.Close()

	if _, err := m.CreateChannel(ctx, "ch", ChannelConfig{MaxMessages: 7, TTL: time.Hour}); err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	if _, err := m.Append(ctx, "ch", []TokenInput{
		{Payload: []byte("a")},
		{Payload: []byte("b"), IdempotencyKey: "k"},
	}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if _, err := m.Ack(ctx, "ch", "consumer-1", 2); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	now = now.Add(time.Minute)
	info, err := m.ResetChannel(ctx, "ch", nil)
	if err != nil {
		t.Fatalf("ResetChannel: %v", err)
	}
	wantConfig := ChannelConfig{MaxMessages: 7, TTL: time.Hour}
	if info.EarliestOffset != 0 || info.LatestOffset != 0 || info.Count != 0 || info.ConsumerCount != 0 {
		t.Fatalf("reset info = %+v, want empty with latest 0", info)
	}
	if info.Config != wantConfig {
		t.Fatalf("config after reset = %+v, want preserved %+v", info.Config, wantConfig)
	}
	if !info.CreatedAt.Equal(now) {
		t.Fatalf("CreatedAt = %s, want refreshed %s", info.CreatedAt, now)
	}
	if tokens, err := m.Read(ctx, "ch", 1, 10); err != nil {
		t.Fatalf("Read: %v", err)
	} else if len(tokens) != 0 {
		t.Fatalf("Read after reset = %d tokens, want 0", len(tokens))
	}
	if _, ok, err := m.AckedOffset(ctx, "ch", "consumer-1"); err != nil {
		t.Fatalf("AckedOffset: %v", err)
	} else if ok {
		t.Fatal("AckedOffset survived ResetChannel")
	}

	// Offsets restart at 1 and the pre-reset idempotency key is forgotten.
	first, err := m.Append(ctx, "ch", []TokenInput{{Payload: []byte("c"), IdempotencyKey: "k"}})
	if err != nil {
		t.Fatalf("Append after reset: %v", err)
	}
	if first[0].Offset != 1 || first[0].Duplicate {
		t.Fatalf("first append after reset = %+v, want offset 1 duplicate false", first[0])
	}
	// Deduplication works again for the new lifetime.
	dup, err := m.Append(ctx, "ch", []TokenInput{{Payload: []byte("c2"), IdempotencyKey: "k"}})
	if err != nil {
		t.Fatalf("Append duplicate after reset: %v", err)
	}
	if dup[0].Offset != 1 || !dup[0].Duplicate {
		t.Fatalf("duplicate append after reset = %+v, want offset 1 duplicate true", dup[0])
	}

	// An explicit config replaces the preserved policy.
	info, err = m.ResetChannel(ctx, "ch", &ChannelConfig{MaxMessages: 5})
	if err != nil {
		t.Fatalf("ResetChannel with config: %v", err)
	}
	if info.Config != (ChannelConfig{MaxMessages: 5}) || info.LatestOffset != 0 {
		t.Fatalf("reset with config = %+v, want config {5, 0} latest 0", info)
	}

	if _, err := m.ResetChannel(ctx, "never-created", nil); !errors.Is(err, ErrChannelNotFound) {
		t.Fatalf("unknown channel = %v, want ErrChannelNotFound", err)
	}
	if _, err := m.ResetChannel(ctx, "bad channel", nil); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("invalid name = %v, want ErrInvalidArgument", err)
	}
	negativeTTL := "-1s"
	if _, err := m.ResetChannel(ctx, "ch", &ChannelConfig{TTL: time.Duration(-1) * time.Second}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("negative ttl (%s) = %v, want ErrInvalidArgument", negativeTTL, err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := m.ResetChannel(ctx, "ch", nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("reset after close = %v, want ErrClosed", err)
	}
}
