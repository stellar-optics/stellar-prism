package streamtest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// SinkHarness is one freshly constructed sink under test, together with what
// the conformance suite needs to know about it.
//
// The suite calls the SinkFactory once per check, so every check starts from
// a new sink and a new destination: a failure in one check cannot leak into
// another.
type SinkHarness struct {
	// Sink is the sink under test. It must be newly constructed and not yet
	// emitted to.
	Sink stream.Sink

	// Delivered, when set, reports how many records have reached the sink's
	// destination so far: lines in a file, messages a fake broker received,
	// rows a fake database inserted. The suite uses it to check that Flush
	// delivers everything Emit accepted, exactly once.
	//
	// Leave it nil when the destination cannot be observed (a metrics
	// exporter, a broadcast server with no subscribers); the suite then
	// checks the error and lifecycle contract only.
	Delivered func() int

	// ConcurrentEmit declares that the sink's Emit (and EmitBatch, if any)
	// may be called from several goroutines at once. The tailer drives a
	// sink from a single goroutine, so this is an extra promise, made by
	// fanout workers and servers that are shared between streams. When set,
	// the suite checks it under concurrent load; run the tests with -race
	// for the check to mean anything.
	ConcurrentEmit bool

	// Records replaces the default fixture: four event records with
	// distinct IDs, ledgers and decodable XDR payloads. Supply your own when
	// the sink only accepts some kinds of record. At least two are needed.
	Records []stream.Record

	// Timeout bounds every individual call the suite makes into the sink,
	// so a sink that deadlocks fails the check instead of hanging the test
	// binary. Zero uses DefaultSinkCallTimeout.
	Timeout time.Duration
}

// SinkFactory builds a new SinkHarness for one conformance check. It runs
// inside that check's subtest, so it can call t.TempDir, t.Cleanup and
// t.Fatal. Everything the harness starts (servers, files, goroutines) should
// be released through t.Cleanup.
type SinkFactory func(t testing.TB) SinkHarness

// DefaultSinkCallTimeout is how long the suite waits for one call into a
// sink (Emit, Flush, Close, ...) before failing the check.
const DefaultSinkCallTimeout = 10 * time.Second

// RunSinkConformance checks that a sink honours the stream.Sink contract the
// tailer and the CLI rely on. Each check runs as its own subtest:
//
//   - EmitThenFlushDelivers: every record Emit accepted has reached the
//     destination once Flush returns.
//   - FlushWithoutRecords: Flush on a fresh sink succeeds and delivers
//     nothing, and so does a second Flush.
//   - RepeatedFlushDoesNotRedeliver: a second Flush after a successful one
//     does not deliver the same records again.
//   - EmitDoesNotModifyTheRecord: the sink leaves the record it was given,
//     including the event it points to, exactly as it was.
//   - EmitBatchDelivers (stream.BatchSink only): EmitBatch delivers every
//     record, and an empty batch is a successful no-op.
//   - EmitContextDelivers (stream.ContextSink only): EmitContext with a
//     live context behaves like Emit.
//   - CloseIsIdempotent (io.Closer only): Close succeeds after a flush, and
//     a second Close returns nil instead of failing or panicking.
//   - EmitAfterCloseFails (io.Closer only): Emit (and EmitBatch) on a
//     closed sink return an error instead of panicking or silently
//     accepting a record nobody will deliver, and Flush on a closed sink
//     does not panic.
//   - ConcurrentEmit (SinkHarness.ConcurrentEmit only): Emit from several
//     goroutines at once delivers every record exactly once.
//
// No call may panic, and every call must return within
// SinkHarness.Timeout.
//
// Third-party sinks can run the same suite from their own tests; see
// docs/contributing/authoring_custom_sinks.md.
func RunSinkConformance(t *testing.T, factory SinkFactory) {
	t.Helper()
	if factory == nil {
		t.Fatal("RunSinkConformance: factory is nil")
	}

	checks := []struct {
		name string
		run  func(t *testing.T, h *harness)
	}{
		{"EmitThenFlushDelivers", checkEmitThenFlushDelivers},
		{"FlushWithoutRecords", checkFlushWithoutRecords},
		{"RepeatedFlushDoesNotRedeliver", checkRepeatedFlushDoesNotRedeliver},
		{"EmitDoesNotModifyTheRecord", checkEmitDoesNotModifyTheRecord},
		{"EmitBatchDelivers", checkEmitBatchDelivers},
		{"EmitContextDelivers", checkEmitContextDelivers},
		{"CloseIsIdempotent", checkCloseIsIdempotent},
		{"EmitAfterCloseFails", checkEmitAfterCloseFails},
		{"ConcurrentEmit", checkConcurrentEmit},
	}
	for _, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			h := newHarness(t, factory)
			check.run(t, h)
		})
	}
}

// harness wraps a SinkHarness with the bookkeeping the checks share.
type harness struct {
	SinkHarness
	closed bool
}

func newHarness(t *testing.T, factory SinkFactory) *harness {
	t.Helper()
	sh := factory(t)
	if sh.Sink == nil {
		t.Fatal("SinkFactory returned a harness without a Sink")
	}
	if sh.Records == nil {
		sh.Records = defaultConformanceRecords()
	}
	if len(sh.Records) < 2 {
		t.Fatalf("SinkHarness.Records holds %d records, want at least 2", len(sh.Records))
	}
	if sh.Timeout <= 0 {
		sh.Timeout = DefaultSinkCallTimeout
	}
	h := &harness{SinkHarness: sh}
	// A check that fails half way still releases what the sink holds, so
	// one failure does not leak goroutines into the next check.
	t.Cleanup(func() {
		if closer, ok := h.Sink.(io.Closer); ok && !h.closed {
			if err := callWithin(h.Timeout, closer.Close); err != nil {
				t.Logf("closing the sink after the check: %v", err)
			}
		}
	})
	return h
}

// defaultConformanceRecords returns four distinct event records whose topic
// and value are a decodable ScVal (the u32 7), so sinks that decode payloads
// exercise their real path.
func defaultConformanceRecords() []stream.Record {
	const scValU32 = "AAAAAwAAAAc="
	base := time.Unix(1700000000, 0).UTC()
	records := make([]stream.Record, 4)
	for i := range records {
		ledger := uint32(100 + i)
		records[i] = Event().
			ID(fmt.Sprintf("%019d-%010d", uint64(ledger)<<32, i)).
			Ledger(ledger).
			At(base.Add(time.Duration(i) * 5 * time.Second)).
			Contract("CBGSBAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAKKY3").
			Topic(scValU32).
			Value(scValU32).
			Build()
		records[i].Event.Type = "contract"
		records[i].Event.TxHash = fmt.Sprintf("%064x", i+1)
		records[i].Event.TxIndex = 1
	}
	return records
}

// call runs one sink operation under the harness timeout, turning a panic
// or a hang into a test failure with the operation's name.
func (h *harness) call(t *testing.T, op string, fn func() error) error {
	t.Helper()
	err := callWithin(h.Timeout, fn)
	var p *panicError
	switch {
	case errors.As(err, &p):
		t.Fatalf("%s panicked: %v", op, p.value)
	case errors.Is(err, errCallTimeout):
		t.Fatalf("%s did not return within %s", op, h.Timeout)
	}
	return err
}

// mustCall is call for an operation that has to succeed.
func (h *harness) mustCall(t *testing.T, op string, fn func() error) {
	t.Helper()
	if err := h.call(t, op, fn); err != nil {
		t.Fatalf("%s error = %v", op, err)
	}
}

func (h *harness) emitAll(t *testing.T) {
	t.Helper()
	for i, r := range h.Records {
		h.mustCall(t, fmt.Sprintf("Emit(record %d)", i), func() error { return h.Sink.Emit(r) })
	}
}

func (h *harness) flush(t *testing.T) {
	t.Helper()
	h.mustCall(t, "Flush()", h.Sink.Flush)
}

func (h *harness) close(t *testing.T) error {
	t.Helper()
	closer, ok := h.Sink.(io.Closer)
	if !ok {
		return nil
	}
	err := h.call(t, "Close()", closer.Close)
	h.closed = true
	return err
}

// assertDelivered checks the destination's count when it is observable.
func (h *harness) assertDelivered(t *testing.T, want int, when string) {
	t.Helper()
	if h.Delivered == nil {
		return
	}
	if got := h.Delivered(); got != want {
		t.Fatalf("%s: destination holds %d records, want %d", when, got, want)
	}
}

func checkEmitThenFlushDelivers(t *testing.T, h *harness) {
	h.emitAll(t)
	h.flush(t)
	h.assertDelivered(t, len(h.Records), "after Emit and Flush")
}

func checkFlushWithoutRecords(t *testing.T, h *harness) {
	h.flush(t)
	h.flush(t)
	h.assertDelivered(t, 0, "after two Flush calls and no Emit")
}

func checkRepeatedFlushDoesNotRedeliver(t *testing.T, h *harness) {
	h.emitAll(t)
	h.flush(t)
	h.flush(t)
	h.assertDelivered(t, len(h.Records), "after a second Flush")
}

func checkEmitDoesNotModifyTheRecord(t *testing.T, h *harness) {
	original := h.Records[0]
	given := cloneRecord(original)
	h.mustCall(t, "Emit()", func() error { return h.Sink.Emit(given) })
	h.flush(t)
	if !reflect.DeepEqual(given, original) {
		t.Fatalf("Emit modified the record it was given:\n got %+v\nwant %+v", given, original)
	}
	if given.Event != nil && original.Event != nil && !reflect.DeepEqual(*given.Event, *original.Event) {
		t.Fatalf("Emit modified the record's event:\n got %+v\nwant %+v", *given.Event, *original.Event)
	}
}

func checkEmitBatchDelivers(t *testing.T, h *harness) {
	batch, ok := h.Sink.(stream.BatchSink)
	if !ok {
		t.Skip("the sink does not implement stream.BatchSink")
	}
	h.mustCall(t, "EmitBatch(empty)", func() error { return batch.EmitBatch(nil) })
	h.mustCall(t, "EmitBatch()", func() error { return batch.EmitBatch(cloneRecords(h.Records)) })
	h.flush(t)
	h.assertDelivered(t, len(h.Records), "after EmitBatch and Flush")
}

func checkEmitContextDelivers(t *testing.T, h *harness) {
	cs, ok := h.Sink.(stream.ContextSink)
	if !ok {
		t.Skip("the sink does not implement stream.ContextSink")
	}
	h.mustCall(t, "EmitContext()", func() error { return cs.EmitContext(context.Background(), h.Records[0]) })
	h.flush(t)
	h.assertDelivered(t, 1, "after EmitContext and Flush")
}

func checkCloseIsIdempotent(t *testing.T, h *harness) {
	if _, ok := h.Sink.(io.Closer); !ok {
		t.Skip("the sink does not implement io.Closer")
	}
	h.emitAll(t)
	h.flush(t)
	if err := h.close(t); err != nil {
		t.Fatalf("first Close() error = %v", err)
	}
	if err := h.close(t); err != nil {
		t.Fatalf("second Close() error = %v, want nil: closing twice must be harmless", err)
	}
	h.assertDelivered(t, len(h.Records), "after Close")
}

func checkEmitAfterCloseFails(t *testing.T, h *harness) {
	if _, ok := h.Sink.(io.Closer); !ok {
		t.Skip("the sink does not implement io.Closer")
	}
	if err := h.close(t); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := h.call(t, "Emit() after Close()", func() error { return h.Sink.Emit(h.Records[0]) }); err == nil {
		t.Fatal("Emit() after Close() error = nil, want an error: a record accepted by a closed sink is never delivered")
	}
	if batch, ok := h.Sink.(stream.BatchSink); ok {
		err := h.call(t, "EmitBatch() after Close()", func() error { return batch.EmitBatch(cloneRecords(h.Records)) })
		if err == nil {
			t.Fatal("EmitBatch() after Close() error = nil, want an error")
		}
	}
	// Flush may succeed (there is nothing left to deliver) or report the
	// closed sink; it must not panic or hang.
	if err := h.call(t, "Flush() after Close()", h.Sink.Flush); err != nil {
		t.Logf("Flush() after Close() error = %v (allowed)", err)
	}
}

func checkConcurrentEmit(t *testing.T, h *harness) {
	if !h.ConcurrentEmit {
		t.Skip("the sink does not declare SinkHarness.ConcurrentEmit")
	}
	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers*len(h.Records))
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i, r := range h.Records {
				r = cloneRecord(r)
				// Distinct IDs, so a sink that de-duplicates by ID still
				// has to deliver every record.
				r.ID = fmt.Sprintf("%s-w%02d-%02d", r.ID, w, i)
				if err := callWithin(h.Timeout, func() error { return h.Sink.Emit(r) }); err != nil {
					errs <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Emit() error = %v", err)
	}
	h.flush(t)
	h.assertDelivered(t, workers*len(h.Records), "after concurrent Emit and Flush")
}

// cloneRecord deep-copies the parts of a record a sink could reach through a
// pointer, so a modification by the sink is visible as a difference.
func cloneRecord(r stream.Record) stream.Record {
	if r.Event != nil {
		e := *r.Event
		e.TopicXDR = append([]string(nil), e.TopicXDR...)
		r.Event = &e
	}
	return r
}

func cloneRecords(records []stream.Record) []stream.Record {
	out := make([]stream.Record, len(records))
	for i, r := range records {
		out[i] = cloneRecord(r)
	}
	return out
}

var errCallTimeout = errors.New("call timed out")

type panicError struct{ value any }

func (p *panicError) Error() string { return fmt.Sprintf("panic: %v", p.value) }

// callWithin runs fn on its own goroutine and waits at most timeout for it.
// A panic is returned as a *panicError and a timeout as errCallTimeout; the
// goroutine of a call that timed out is abandoned, which is acceptable in a
// test that is about to fail.
func callWithin(timeout time.Duration, fn func() error) error {
	done := make(chan error, 1)
	go func() {
		defer func() {
			if v := recover(); v != nil {
				done <- &panicError{value: v}
			}
		}()
		done <- fn()
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		return errCallTimeout
	}
}
