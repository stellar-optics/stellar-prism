package sink

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

type fakePublishResult struct {
	done chan struct{}
	err  error
}

func newImmediateResult(err error) fakePublishResult {
	ch := make(chan struct{})
	close(ch)
	return fakePublishResult{done: ch, err: err}
}

func newDelayedResult(delay time.Duration, err error) fakePublishResult {
	ch := make(chan struct{})
	time.AfterFunc(delay, func() { close(ch) })
	return fakePublishResult{done: ch, err: err}
}

func (r fakePublishResult) Get(ctx context.Context) (string, error) {
	select {
	case <-r.done:
		return "id", r.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

type fakePublisher struct {
	mu                    sync.Mutex
	enableMessageOrdering bool
	messages              []*pubsub.Message
	resumedKeys           []string
	pausedKeys            map[string]bool
	failOnceForKey        map[string]bool
	delay                 time.Duration
	stopped               bool
}

func newFakePublisher() *fakePublisher {
	return &fakePublisher{
		pausedKeys:     make(map[string]bool),
		failOnceForKey: make(map[string]bool),
	}
}

func (f *fakePublisher) SetEnableMessageOrdering(enabled bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.enableMessageOrdering = enabled
}

func (f *fakePublisher) ResumePublish(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resumedKeys = append(f.resumedKeys, key)
	delete(f.pausedKeys, key)
}

func (f *fakePublisher) Stop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stopped = true
}

func (f *fakePublisher) Publish(_ context.Context, m *pubsub.Message) PublishResult {
	f.mu.Lock()
	defer f.mu.Unlock()

	// Mirror Google Cloud Pub/Sub client behaviour: reject any non-empty
	// OrderingKey if EnableMessageOrdering is not true.
	if m.OrderingKey != "" && !f.enableMessageOrdering {
		return newImmediateResult(errors.New("pubsub: EnableMessageOrdering must be set when using OrderingKey"))
	}
	if m.OrderingKey != "" && f.pausedKeys[m.OrderingKey] {
		return newImmediateResult(fmt.Errorf("pubsub: publishing for ordering key %q is paused", m.OrderingKey))
	}
	f.messages = append(f.messages, m)
	if m.OrderingKey != "" && f.failOnceForKey[m.OrderingKey] {
		delete(f.failOnceForKey, m.OrderingKey)
		f.pausedKeys[m.OrderingKey] = true
		return newImmediateResult(errors.New("simulated publish failure"))
	}
	if f.delay > 0 {
		return newDelayedResult(f.delay, nil)
	}
	return newImmediateResult(nil)
}

func TestPubSubSinkUsesContractOrderingKeyAndEnablesOrdering(t *testing.T) {
	t.Parallel()
	f := newFakePublisher()
	s, err := NewPubSubSink(f, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Emit(stream.Record{ID: "1", Sequence: 100, Kind: stream.KindEvent, Event: &stream.Event{ContractID: "C"}}); err != nil {
		t.Fatal(err)
	}
	// Non-event record must NOT use ledger sequence as an ordering key.
	if err := s.Emit(stream.Record{ID: "2", Sequence: 100, Kind: stream.KindLedger, Close: &stream.LedgerClose{Hash: "abc"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}

	if !f.enableMessageOrdering {
		t.Fatal("EnableMessageOrdering = false, want true when contract ordering is used")
	}
	if len(f.messages) != 2 {
		t.Fatalf("published %d messages, want 2", len(f.messages))
	}
	if f.messages[0].OrderingKey != "C" {
		t.Fatalf("event message OrderingKey = %q, want %q", f.messages[0].OrderingKey, "C")
	}
	if f.messages[1].OrderingKey != "" {
		t.Fatalf("ledger message OrderingKey = %q, want empty", f.messages[1].OrderingKey)
	}
}

func TestPubSubSinkOrderingNoneDisablesOrderingKey(t *testing.T) {
	t.Parallel()
	f := newFakePublisher()
	s, err := NewPubSubSinkWithOptions(f, PubSubOptions{
		Ordering: PubSubOrderingNone,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Emit(stream.Record{ID: "1", Sequence: 100, Kind: stream.KindEvent, Event: &stream.Event{ContractID: "C"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	if f.enableMessageOrdering {
		t.Fatal("EnableMessageOrdering = true, want false when ordering=none")
	}
	if len(f.messages) != 1 || f.messages[0].OrderingKey != "" {
		t.Fatalf("got messages %+v, want single message with empty OrderingKey", f.messages)
	}
}

func TestPubSubSinkFailedPublishResumesOrderingKey(t *testing.T) {
	t.Parallel()
	f := newFakePublisher()
	f.failOnceForKey["C1"] = true

	s, err := NewPubSubSink(f, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Emit(stream.Record{ID: "1", Kind: stream.KindEvent, Event: &stream.Event{ContractID: "C1"}}); err != nil {
		t.Fatalf("Emit() unexpected sync error = %v", err)
	}
	if err := s.Flush(); err == nil {
		t.Fatal("Flush() = nil, want error for failed publish")
	}
	if len(f.resumedKeys) != 1 || f.resumedKeys[0] != "C1" {
		t.Fatalf("resumedKeys = %v, want [C1]", f.resumedKeys)
	}

	// Subsequent record for C1 must succeed now that ResumePublish was called.
	if err := s.Emit(stream.Record{ID: "2", Kind: stream.KindEvent, Event: &stream.Event{ContractID: "C1"}}); err != nil {
		t.Fatalf("second Emit() error = %v", err)
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("second Flush() error = %v", err)
	}
}

func TestPubSubSinkTimeoutCancelsStuckGet(t *testing.T) {
	t.Parallel()
	f := newFakePublisher()
	f.delay = 2 * time.Second

	s, err := NewPubSubSinkWithOptions(f, PubSubOptions{
		Timeout: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Emit(stream.Record{ID: "1", Kind: stream.KindEvent, Event: &stream.Event{ContractID: "C"}}); err != nil {
		t.Fatal(err)
	}
	err = s.Flush()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Flush() error = %v, want context.DeadlineExceeded", err)
	}
}

func TestPubSubSinkEmitBatchBatchesAsynchronously(t *testing.T) {
	t.Parallel()
	f := newFakePublisher()
	f.delay = 10 * time.Millisecond

	s, err := NewPubSubSinkWithOptions(f, PubSubOptions{
		MaxOutstanding: 20,
		Timeout:        5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	const count = 20
	records := make([]stream.Record, count)
	for i := range records {
		records[i] = stream.Record{
			ID:       fmt.Sprintf("%010d", i+1),
			Sequence: 100,
			Kind:     stream.KindEvent,
			Event:    &stream.Event{ContractID: "C"},
		}
	}

	start := time.Now()
	if err := s.EmitBatch(records); err != nil {
		t.Fatalf("EmitBatch() error = %v", err)
	}
	elapsed := time.Since(start)
	// Synchronous publishing would take >= 200ms (20 * 10ms). Async batching
	// completes in roughly one 10ms RTT.
	if elapsed >= 150*time.Millisecond {
		t.Fatalf("EmitBatch(%d) took %v, expected batched async completion well under 150ms", count, elapsed)
	}
}

func BenchmarkPubSubSinkEmitBatch10msPublisher(b *testing.B) {
	f := newFakePublisher()
	f.delay = 10 * time.Millisecond

	s, err := NewPubSubSinkWithOptions(f, PubSubOptions{
		MaxOutstanding: 20,
		Timeout:        5 * time.Second,
	})
	if err != nil {
		b.Fatal(err)
	}
	records := make([]stream.Record, 20)
	for i := range records {
		records[i] = stream.Record{
			ID:       fmt.Sprintf("%010d", i+1),
			Sequence: 100,
			Kind:     stream.KindEvent,
			Event:    &stream.Event{ContractID: "C"},
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := s.EmitBatch(records); err != nil {
			b.Fatal(err)
		}
	}
}
