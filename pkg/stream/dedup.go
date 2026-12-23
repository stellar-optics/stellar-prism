package stream

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

// DefaultDedupWindow is the default number of event fingerprints retained by
// prism events' --dedup-window.
//
// One page of events is 200 records, and a re-poll after a reconnect replays
// at most the last page, so a window significantly larger than a page keeps
// the whole replay inside memory while staying fixed and small.
const DefaultDedupWindow = 10_000

// DefaultDedupPersist is how many of the most recent de-duplication
// fingerprints are saved with each state checkpoint when no other limit is
// configured.
//
// A restart or failover resumes from the checkpoint, and the replay that
// produces is at most the last page (200 records). Persisting a little more
// than a page covers that replay while adding only a few kilobytes to each
// checkpoint, however large the in-memory window is.
const DefaultDedupPersist = 256

// Dedup is a fixed-capacity, memory-bounded deduplicator: a ring buffer of
// recently seen keys backed by a set for O(1) lookups.
//
// The ring bounds memory by count, not by elapsed time, which is deliberate.
// A time window would make the memory ceiling depend on traffic, and the
// failure mode of a hot contract would be unbounded growth — exactly what a
// streaming tool must avoid. When the buffer is full, the oldest key is
// evicted before the new one is inserted, so Dedup never holds more than its
// capacity.
//
// See docs/architecture/deduplication_internals.md for fingerprint and
// content-hash computation details, memory sizing formulas, and window
// selection guidelines.
//
// Dedup is not safe for concurrent use. It is driven by a single tailer
// goroutine, and a sink wrapper is emitted from that same goroutine.
type Dedup struct {
	// capacity is the maximum number of keys retained. Zero (or negative)
	// disables deduplication entirely: every key is allowed and nothing is
	// remembered.
	capacity int
	// ring stores the keys in insertion order. The slot at next is the
	// oldest key once the ring has wrapped.
	ring []string
	// seen answers "was this key recorded?" without scanning the ring.
	seen map[string]struct{}
	// next is the slot the next insertion overwrites.
	next int
	// filled distinguishes unused slots from valid empty keys.
	filled int
	// dropped counts duplicate keys refused since construction.
	dropped int
}

// EventDedupCache is the event-oriented name for Dedup.
type EventDedupCache = Dedup

// NewDedup returns a Dedup retaining at most capacity keys.
//
// A non-positive capacity returns a usable, disabled Dedup rather than nil,
// so callers can treat deduplication as a flag without a nil check. A zero
// DefaultDedupWindow is not substituted here: choosing a default is the
// caller's decision, and silently enabling deduplication would change
// existing output.
func NewDedup(capacity int) *Dedup {
	if capacity <= 0 {
		return &Dedup{}
	}
	return &Dedup{
		capacity: capacity,
		ring:     make([]string, capacity),
		seen:     make(map[string]struct{}, capacity),
	}
}

// NewEventDedupCache returns an event deduplication cache retaining at most
// capacity event IDs.
func NewEventDedupCache(capacity int) *EventDedupCache {
	return NewDedup(capacity)
}

// Cap reports the maximum number of keys the Dedup retains. A disabled Dedup
// reports zero.
func (d *Dedup) Cap() int { return d.capacity }

// Len reports how many keys are currently retained.
func (d *Dedup) Len() int {
	if d == nil || d.seen == nil {
		return 0
	}
	return len(d.seen)
}

// Dropped reports how many duplicate keys have been refused.
func (d *Dedup) Dropped() int {
	if d == nil {
		return 0
	}
	return d.dropped
}

// Allow reports whether key is new, and records it when it is.
//
// A key that is already retained returns false and does not disturb its
// insertion position: a replay is the same item, not a newer one. A disabled
// Dedup always returns true.
func (d *Dedup) Allow(key string) bool {
	if d == nil || d.capacity == 0 {
		return true
	}

	if _, ok := d.seen[key]; ok {
		d.dropped++
		return false
	}

	// The slot about to be overwritten holds the oldest key, so evict it
	// before inserting. This is what keeps the set and the ring in step and
	// memory bounded.
	if d.filled == d.capacity {
		old := d.ring[d.next]
		delete(d.seen, old)
	} else {
		d.filled++
	}
	d.ring[d.next] = key
	d.seen[key] = struct{}{}
	d.next = (d.next + 1) % d.capacity
	return true
}

// Contains reports whether key is currently retained. It is a diagnostic
// helper; output filtering should use Allow so the window keeps advancing.
func (d *Dedup) Contains(key string) bool {
	if d == nil || d.seen == nil {
		return false
	}
	_, ok := d.seen[key]
	return ok
}

// Snapshot returns up to limit of the most recently recorded keys, oldest
// first, so that Restore replays them in their original order. A limit of
// zero or less returns every retained key. A disabled or empty Dedup returns nil.
//
// The returned slice is a copy: the caller may keep or modify it.
func (d *Dedup) Snapshot(limit int) []string {
	if d == nil || d.capacity == 0 || d.filled == 0 {
		return nil
	}
	n := d.filled
	if limit > 0 && limit < n {
		n = limit
	}
	out := make([]string, n)
	// The newest key sits just before next; walk back n slots from there.
	start := d.next - n
	if start < 0 {
		start += d.capacity
	}
	for i := range n {
		out[i] = d.ring[(start+i)%d.capacity]
	}
	return out
}

// Restore records keys, oldest first, as if each had passed through Allow,
// without counting any of them as dropped. It is how a window saved by
// Snapshot is reloaded after a restart: keys already retained keep their
// position, and when keys outnumber the capacity only the newest are kept.
func (d *Dedup) Restore(keys []string) {
	if d == nil || d.capacity == 0 {
		return
	}
	dropped := d.dropped
	for _, key := range keys {
		d.Allow(key)
	}
	d.dropped = dropped
}

// Reset forgets every retained key while keeping the configured capacity.
func (d *Dedup) Reset() {
	if d == nil {
		return
	}
	if d.seen != nil {
		clear(d.seen)
	}
	clear(d.ring)
	d.next = 0
	d.filled = 0
}

// EventKey derives the de-duplication fingerprint of an event record.
//
// The server's event ID is the identity: a re-poll after a reconnect replays
// the same ID, which is exactly the duplicate to suppress. ID is preferred
// over the topic/value payload because two genuinely distinct events can be
// byte-identical — a contract may emit the same topics and value twice in one
// operation — while their IDs are still different.
//
// A record with no ID (a hand-built source, or a test) falls back to a
// content fingerprint over the event's locator and payload, so such a stream
// still de-duplicates repeated deliveries. The fallback is deliberately
// scoped to records that cannot offer a stable identity.
func EventKey(r Record) string {
	if r.ID != "" {
		return string(r.Kind) + ":id:" + r.ID
	}
	if r.Event == nil {
		return ""
	}

	e := r.Event
	var b strings.Builder
	b.Grow(128)
	b.WriteString("ev:content:")
	b.WriteString(strconv.FormatUint(uint64(r.Sequence), 10))
	b.WriteByte(':')
	b.WriteString(e.ContractID)
	b.WriteByte(':')
	b.WriteString(e.TxHash)
	b.WriteByte(':')
	b.WriteString(strconv.FormatUint(uint64(e.TxIndex), 10))
	b.WriteByte(':')
	b.WriteString(strconv.FormatUint(uint64(e.OpIndex), 10))
	b.WriteByte(':')
	b.WriteString(e.Type)

	// Hash the payload so the retained key is fixed-size regardless of event
	// size; a window of large events would otherwise be bounded by count but
	// not by bytes.
	h := sha256.New()
	for _, topic := range e.TopicXDR {
		_, _ = h.Write([]byte(topic))
		_, _ = h.Write([]byte{0})
	}
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(e.ValueXDR))
	b.WriteByte(':')
	b.WriteString(hex.EncodeToString(h.Sum(nil)))
	return b.String()
}

// DedupSink wraps a Sink and suppresses duplicate event fingerprints.
//
// It sits on the output seam, not inside the tailer, for the same reason
// PatternSink does: the tailer's guarantee is about not losing, skipping or
// repeating records from the *stream*, while this wrapper is about collapsing
// equivalent records that a re-poll produced. Dropping one here still counts
// as delivered, so the cursor advances past it exactly once.
type DedupSink struct {
	inner Sink
	dedup *Dedup
}

// NewDedupSink returns a Sink that emits each event fingerprint at most once
// in a window of capacity. A non-positive capacity returns a wrapper that
// passes every record through, so the caller does not need to special-case a
// disabled flag.
func NewDedupSink(inner Sink, capacity int) *DedupSink {
	return &DedupSink{inner: inner, dedup: NewDedup(capacity)}
}

// Emit implements Sink.
//
// A fingerprint is recorded only once the inner sink has accepted the
// record. A record the inner sink refused was not delivered, so remembering
// it would make a retry — or, once the window is persisted, the next run —
// drop it as a duplicate of something nobody received.
func (s *DedupSink) Emit(r Record) error {
	key := EventKey(r)
	if key != "" && s.dedup.Contains(key) {
		s.dedup.dropped++
		return nil
	}
	if err := s.inner.Emit(r); err != nil {
		return err
	}
	if key != "" {
		s.dedup.Allow(key)
	}
	return nil
}

// EmitBatch implements BatchSink, preserving per-record de-duplication and
// forwarding the survivors in order. As with Emit, the survivors'
// fingerprints are recorded only after the inner sink accepted them.
func (s *DedupSink) EmitBatch(records []Record) error {
	survivors := make([]Record, 0, len(records))
	keys := make([]string, 0, len(records))
	var inBatch map[string]struct{}
	for _, r := range records {
		key := EventKey(r)
		if key != "" {
			if s.dedup.Contains(key) {
				s.dedup.dropped++
				continue
			}
			if _, dup := inBatch[key]; dup {
				s.dedup.dropped++
				continue
			}
			if inBatch == nil {
				inBatch = make(map[string]struct{}, len(records))
			}
			inBatch[key] = struct{}{}
		}
		survivors = append(survivors, r)
		keys = append(keys, key)
	}
	if len(survivors) == 0 {
		return nil
	}
	if batch, ok := s.inner.(BatchSink); ok {
		if err := batch.EmitBatch(survivors); err != nil {
			return err
		}
		s.remember(keys)
		return nil
	}
	for i, r := range survivors {
		if err := s.inner.Emit(r); err != nil {
			return err
		}
		s.remember(keys[i : i+1])
	}
	return nil
}

// remember records delivered fingerprints, skipping records without one.
func (s *DedupSink) remember(keys []string) {
	for _, key := range keys {
		if key != "" {
			s.dedup.Allow(key)
		}
	}
}

// Window returns the de-duplication window the sink filters through, so the
// tailer can persist it with each checkpoint (Options.DedupWindow) and
// restore it after a restart.
func (s *DedupSink) Window() *Dedup { return s.dedup }

// Flush implements Sink.
func (s *DedupSink) Flush() error { return s.inner.Flush() }

// Dropped reports how many duplicate events this sink has suppressed.
func (s *DedupSink) Dropped() int { return s.dedup.Dropped() }

// Reset forgets retained fingerprints while preserving the dropped count.
func (s *DedupSink) Reset() { s.dedup.Reset() }

// String describes the window for diagnostics.
func (s *DedupSink) String() string {
	return fmt.Sprintf("dedup(window=%d)", s.dedup.Cap())
}
