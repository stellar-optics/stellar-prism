package sink_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// childSink is a MultiSink child that is safe to read while its worker
// writes: it records what it took, can fail on demand, and can be held on a
// gate to stand in for a slow destination.
type childSink struct {
	mu      sync.Mutex
	ids     []string
	calls   int
	err     error
	flushes int
	closes  int
	gate    chan struct{}
	took    chan struct{}
}

func (c *childSink) Emit(r stream.Record) error {
	if c.gate != nil {
		<-c.gate
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if c.err != nil {
		return c.err
	}
	c.ids = append(c.ids, r.ID)
	if c.took != nil {
		c.took <- struct{}{}
	}
	return nil
}

func (c *childSink) Flush() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.flushes++
	return nil
}

func (c *childSink) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closes++
	return nil
}

func (c *childSink) setErr(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.err = err
}

func (c *childSink) taken() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.ids...)
}

func (c *childSink) emitCalls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func numbered(n int) []stream.Record {
	out := make([]stream.Record, n)
	for i := range out {
		r := eventRecord()
		r.ID = fmt.Sprintf("%019d-%010d", 1000+i, 0)
		out[i] = r
	}
	return out
}

func newMulti(t *testing.T, children []stream.Sink, opts sink.MultiSinkOptions) *sink.MultiSink {
	t.Helper()
	opts.Meter = sdkmetric.NewMeterProvider().Meter("test")
	m, err := sink.NewMultiSink(children, opts)
	if err != nil {
		t.Fatalf("NewMultiSink() error = %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return m
}

// TestMultiSinkSlowChildDoesNotDelayOthers is #534's acceptance test: a child
// stuck on every write must not hold the others back. Before the bulkhead,
// MultiSink wrote to its children one after another under one lock, so the
// fast child saw nothing until the slow one returned.
func TestMultiSinkSlowChildDoesNotDelayOthers(t *testing.T) {
	t.Parallel()

	slow := &childSink{gate: make(chan struct{})}
	fast := &childSink{took: make(chan struct{}, 8)}
	m := newMulti(t, []stream.Sink{slow, fast}, sink.MultiSinkOptions{})

	records := numbered(5)
	for _, r := range records {
		if err := m.Emit(r); err != nil {
			t.Fatalf("Emit() error = %v", err)
		}
	}
	deadline := time.After(5 * time.Second)
	for range records {
		select {
		case <-fast.took:
		case <-deadline:
			t.Fatalf("the fast child took %d of %d records while the slow one was stuck", len(fast.taken()), len(records))
		}
	}
	if got := slow.emitCalls(); got != 0 {
		t.Fatalf("the slow child finished %d writes while gated", got)
	}

	close(slow.gate)
	if err := m.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}
	if got := len(slow.taken()); got != len(records) {
		t.Errorf("after Flush the slow child has %d records, want %d", got, len(records))
	}
}

// TestMultiSinkFailFast pins the default policy: a failed delivery stops the
// stream. It is returned from Flush (so the cursor is not committed past it)
// and from every later Emit, the healthy child is never sent a record twice,
// and nothing more is accepted.
func TestMultiSinkFailFast(t *testing.T) {
	t.Parallel()

	for _, policy := range []sink.MultiSinkPolicy{"", sink.MultiSinkFailFast, sink.MultiSinkAbortAll} {
		t.Run(fmt.Sprintf("policy %q", policy), func(t *testing.T) {
			t.Parallel()

			healthy := &childSink{}
			failing := &childSink{err: errors.New("webhook down")}
			m := newMulti(t, []stream.Sink{healthy, failing}, sink.MultiSinkOptions{Policy: policy, Names: []string{"stdout", "webhook"}})
			records := numbered(2)

			if err := m.Emit(records[0]); err != nil {
				t.Fatalf("first Emit() error = %v, want it to queue", err)
			}
			err := m.Flush()
			if err == nil || !strings.Contains(err.Error(), "webhook: record "+records[0].ID+": webhook down") {
				t.Fatalf("Flush() error = %v, want the webhook's failure", err)
			}
			if err := m.Emit(records[1]); err == nil {
				t.Fatal("Emit() after a fail-fast failure = nil, want the latched failure")
			}
			if err := m.Flush(); err == nil {
				t.Fatal("a later Flush() = nil, want the failure to stay latched")
			}
			if got := healthy.taken(); len(got) != 1 || got[0] != records[0].ID {
				t.Errorf("healthy child took %v, want only %s, once", got, records[0].ID)
			}
		})
	}
}

// TestMultiSinkBestEffort drops a failing child's deliveries and keeps the
// stream going.
func TestMultiSinkBestEffort(t *testing.T) {
	t.Parallel()

	var observed atomic.Int64
	healthy := &childSink{}
	failing := &childSink{err: errors.New("webhook down")}
	m := newMulti(t, []stream.Sink{healthy, failing}, sink.MultiSinkOptions{
		Policy:           sink.MultiSinkBestEffort,
		BreakerThreshold: -1,
		OnError:          func(error) { observed.Add(1) },
	})
	for _, r := range numbered(3) {
		if err := m.Emit(r); err != nil {
			t.Fatalf("Emit() error = %v", err)
		}
	}
	if err := m.Flush(); err != nil {
		t.Fatalf("Flush() error = %v, want best-effort to carry on", err)
	}
	if got := len(healthy.taken()); got != 3 {
		t.Errorf("healthy child took %d records, want 3", got)
	}
	if got := m.Dropped(); got != 3 {
		t.Errorf("Dropped() = %d, want 3", got)
	}
	if got := observed.Load(); got != 3 {
		t.Errorf("OnError saw %d drops, want 3", got)
	}
}

// TestMultiSinkDLQ dead-letters failed deliveries, and stops the stream only
// when dead-lettering itself fails.
func TestMultiSinkDLQ(t *testing.T) {
	t.Parallel()

	for _, policy := range []sink.MultiSinkPolicy{sink.MultiSinkDLQ, sink.MultiSinkContinueAndDLQ} {
		t.Run(fmt.Sprintf("policy %q", policy), func(t *testing.T) {
			t.Parallel()

			var mu sync.Mutex
			var dead []string
			healthy := &childSink{}
			failing := &childSink{err: errors.New("webhook down")}
			m := newMulti(t, []stream.Sink{healthy, failing}, sink.MultiSinkOptions{
				Policy:           policy,
				BreakerThreshold: -1,
				OnFailure: func(r stream.Record, err error) error {
					mu.Lock()
					defer mu.Unlock()
					dead = append(dead, r.ID)
					return nil
				},
			})
			for _, r := range numbered(3) {
				if err := m.Emit(r); err != nil {
					t.Fatalf("Emit() error = %v", err)
				}
			}
			if err := m.Flush(); err != nil {
				t.Fatalf("Flush() error = %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(dead) != 3 {
				t.Errorf("dead-lettered %v, want all 3 failed deliveries", dead)
			}
			if got := len(healthy.taken()); got != 3 {
				t.Errorf("healthy child took %d records, want 3", got)
			}
		})
	}

	t.Run("a failing dead letter queue stops the stream", func(t *testing.T) {
		t.Parallel()
		m := newMulti(t, []stream.Sink{&childSink{err: errors.New("webhook down")}}, sink.MultiSinkOptions{
			Policy:    sink.MultiSinkDLQ,
			OnFailure: func(stream.Record, error) error { return errors.New("dlq disk full") },
		})
		if err := m.Emit(numbered(1)[0]); err != nil {
			t.Fatalf("Emit() error = %v", err)
		}
		if err := m.Flush(); err == nil || !strings.Contains(err.Error(), "dlq disk full") {
			t.Fatalf("Flush() error = %v, want the dead letter failure", err)
		}
	})
}

// fakeNow is a settable clock for the breakers.
type fakeNow struct{ t atomic.Int64 }

func (f *fakeNow) now() time.Time          { return time.Unix(0, f.t.Load()) }
func (f *fakeNow) advance(d time.Duration) { f.t.Add(int64(d)) }

// TestMultiSinkCircuitBreaker walks one child's breaker through its states:
// it opens after the threshold of consecutive failures, rejects deliveries
// without calling the child while open, lets one probe through once the
// cooldown has passed (half-open), closes after a successful probe, and
// re-opens after a failed one.
func TestMultiSinkCircuitBreaker(t *testing.T) {
	t.Parallel()

	clock := &fakeNow{}
	child := &childSink{err: errors.New("down")}
	m := newMulti(t, []stream.Sink{child}, sink.MultiSinkOptions{
		Policy:           sink.MultiSinkBestEffort,
		BreakerThreshold: 2,
		BreakerCooldown:  10 * time.Second,
		Now:              clock.now,
	})
	records := numbered(8)
	emit := func(r stream.Record) {
		t.Helper()
		if err := m.Emit(r); err != nil {
			t.Fatalf("Emit() error = %v", err)
		}
		if err := m.Flush(); err != nil {
			t.Fatalf("Flush() error = %v", err)
		}
	}
	state := func() sink.BreakerState { return m.BreakerStates()[0] }

	emit(records[0])
	if state() != sink.BreakerClosed {
		t.Fatalf("after one failure the breaker is %s, want closed", state())
	}
	emit(records[1])
	if state() != sink.BreakerOpen {
		t.Fatalf("after two failures the breaker is %s, want open", state())
	}

	emit(records[2])
	if got := child.emitCalls(); got != 2 {
		t.Fatalf("an open breaker still called the child (%d calls, want 2)", got)
	}

	clock.advance(10 * time.Second)
	if state() != sink.BreakerHalfOpen {
		t.Fatalf("after the cooldown the breaker is %s, want half-open", state())
	}
	emit(records[3]) // the probe fails
	if state() != sink.BreakerOpen {
		t.Fatalf("after a failed probe the breaker is %s, want open again", state())
	}
	if got := child.emitCalls(); got != 3 {
		t.Fatalf("half-open let %d calls through, want exactly the one probe", got-2)
	}

	clock.advance(10 * time.Second)
	child.setErr(nil)
	emit(records[4]) // the probe succeeds
	if state() != sink.BreakerClosed {
		t.Fatalf("after a successful probe the breaker is %s, want closed", state())
	}
	emit(records[5])
	if got := child.taken(); len(got) != 2 {
		t.Errorf("the recovered child took %v, want the probe and the next record", got)
	}
}

// TestMultiSinkExportsBreakerState checks the breaker gauge, one data point
// per child: 0 closed, 2 open.
func TestMultiSinkExportsBreakerState(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	healthy := &childSink{}
	failing := &childSink{err: errors.New("down")}
	m, err := sink.NewMultiSink([]stream.Sink{healthy, failing}, sink.MultiSinkOptions{
		Policy:           sink.MultiSinkBestEffort,
		BreakerThreshold: 1,
		Names:            []string{"kafka", "webhook"},
		Meter:            provider.Meter("test"),
	})
	if err != nil {
		t.Fatalf("NewMultiSink() error = %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })
	if err := m.Emit(numbered(1)[0]); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}
	if err := m.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	got := map[string]int64{}
	for _, scope := range rm.ScopeMetrics {
		for _, md := range scope.Metrics {
			if md.Name != "prism.sink.breaker.state" {
				continue
			}
			gauge, ok := md.Data.(metricdata.Gauge[int64])
			if !ok {
				t.Fatalf("prism.sink.breaker.state is %T, want an int64 gauge", md.Data)
			}
			for _, dp := range gauge.DataPoints {
				name, _ := dp.Attributes.Value(attribute.Key("sink"))
				got[name.AsString()] = dp.Value
			}
		}
	}
	want := map[string]int64{"kafka": int64(sink.BreakerClosed), "webhook": int64(sink.BreakerOpen)}
	if len(got) != len(want) || got["kafka"] != want["kafka"] || got["webhook"] != want["webhook"] {
		t.Errorf("breaker gauge = %v, want %v", got, want)
	}
}

// TestMultiSinkQueueOverflow covers a child too slow to keep its queue from
// filling: best-effort drops for that child and dlq dead-letters, so neither
// ever blocks the stream.
func TestMultiSinkQueueOverflow(t *testing.T) {
	t.Parallel()

	slow := &childSink{gate: make(chan struct{})}
	var dead atomic.Int64
	m := newMulti(t, []stream.Sink{slow}, sink.MultiSinkOptions{
		Policy:    sink.MultiSinkDLQ,
		QueueSize: 1,
		OnFailure: func(stream.Record, error) error { dead.Add(1); return nil },
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, r := range numbered(5) {
			if err := m.Emit(r); err != nil {
				t.Errorf("Emit() error = %v", err)
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Emit blocked on a full queue under the dlq policy")
	}
	close(slow.gate)
	if err := m.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}
	if got := int64(len(slow.taken())) + dead.Load(); got != 5 {
		t.Errorf("delivered %d and dead-lettered %d, want every one of 5 records accounted for", len(slow.taken()), dead.Load())
	}
	if dead.Load() == 0 {
		t.Error("nothing overflowed to the dead letter queue with a queue of one and a stuck child")
	}
}

func TestMultiSinkRejectsBadConfiguration(t *testing.T) {
	t.Parallel()

	if _, err := sink.NewMultiSink(nil, sink.MultiSinkOptions{Policy: "sometimes"}); err == nil {
		t.Error("an unknown policy was accepted")
	}
	if _, err := sink.NewMultiSink(nil, sink.MultiSinkOptions{Policy: sink.MultiSinkDLQ}); err == nil {
		t.Error("the dlq policy was accepted without OnFailure")
	}
}

func TestMultiSinkClosesEveryChild(t *testing.T) {
	t.Parallel()

	first := &childSink{}
	second := &childSink{}
	m, err := sink.NewMultiSink([]stream.Sink{first, second}, sink.MultiSinkOptions{Meter: sdkmetric.NewMeterProvider().Meter("test")})
	if err != nil {
		t.Fatal(err)
	}
	records := numbered(3)
	for _, r := range records {
		if err := m.Emit(r); err != nil {
			t.Fatalf("Emit() error = %v", err)
		}
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if first.closes != 1 || second.closes != 1 {
		t.Errorf("closes = %d/%d, want 1/1", first.closes, second.closes)
	}
	if got := len(second.taken()); got != len(records) {
		t.Errorf("Close dropped queued records: the child took %d of %d", got, len(records))
	}
	if err := m.Close(); err != nil {
		t.Errorf("a second Close() = %v, want nil", err)
	}
	if err := m.Emit(records[0]); !errors.Is(err, sink.ErrMultiSinkClosed) {
		t.Errorf("Emit() after Close = %v, want ErrMultiSinkClosed", err)
	}
}

// TestDeadLetterToWritesReplayableEntries checks the dead letter lines the
// dlq policy writes: one DLQEntry per failed delivery, stage "delivery",
// carrying the record and the reason, which is what `prism dlq replay` reads.
func TestDeadLetterToWritesReplayableEntries(t *testing.T) {
	t.Parallel()

	var buf strings.Builder
	at := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	onFailure := sink.DeadLetterTo(&buf, func() time.Time { return at })

	failing := &childSink{err: errors.New("webhook down")}
	m := newMulti(t, []stream.Sink{failing}, sink.MultiSinkOptions{
		Policy:           sink.MultiSinkDLQ,
		BreakerThreshold: -1,
		OnFailure:        onFailure,
		Names:            []string{"webhook"},
	})
	records := numbered(2)
	for _, r := range records {
		if err := m.Emit(r); err != nil {
			t.Fatalf("Emit() error = %v", err)
		}
	}
	if err := m.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}

	dec := json.NewDecoder(strings.NewReader(buf.String()))
	for i, want := range records {
		var entry sink.DLQEntry
		if err := dec.Decode(&entry); err != nil {
			t.Fatalf("entry %d does not decode as a DLQEntry: %v\n%s", i, err, buf.String())
		}
		if entry.Kind != sink.DLQKind || entry.Stage != sink.DLQStageDelivery || entry.Version != "1" {
			t.Errorf("entry %d = kind %q stage %q version %q, want dlq/delivery/1", i, entry.Kind, entry.Stage, entry.Version)
		}
		if entry.Record == nil || entry.Record.ID != want.ID {
			t.Errorf("entry %d record = %+v, want %s", i, entry.Record, want.ID)
		}
		if !strings.Contains(entry.Error, "webhook: record "+want.ID+": webhook down") {
			t.Errorf("entry %d error = %q", i, entry.Error)
		}
		if entry.FailedAt != at.Format(time.RFC3339Nano) {
			t.Errorf("entry %d failedAt = %q", i, entry.FailedAt)
		}
	}
}
