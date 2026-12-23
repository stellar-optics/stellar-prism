package streamtest_test

import (
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
	"github.com/stellar-optics/stellar-prism/pkg/streamtest"
)

// TestRunSinkConformanceAcceptsAConformingSink runs the suite against the
// package's own RecordingSink, which honours the whole contract.
func TestRunSinkConformanceAcceptsAConformingSink(t *testing.T) {
	t.Parallel()

	streamtest.RunSinkConformance(t, func(testing.TB) streamtest.SinkHarness {
		s := &conformingSink{}
		return streamtest.SinkHarness{Sink: s, Delivered: s.delivered, ConcurrentEmit: true}
	})
}

// subjectEnv names the broken sink a re-executed test binary runs the suite
// against.
const subjectEnv = "PRISM_STREAMTEST_CONFORMANCE_SUBJECT"

// TestRunSinkConformanceCatchesBrokenSinks proves the suite can fail: each
// broken sink below violates one rule, and the suite, run in a child test
// process, has to report that rule's check. A conformance suite that passes
// everything protects nothing.
func TestRunSinkConformanceCatchesBrokenSinks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		subject string
		check   string
	}{
		{subject: "drops-on-flush", check: "EmitThenFlushDelivers"},
		{subject: "redelivers-on-flush", check: "RepeatedFlushDoesNotRedeliver"},
		{subject: "mutates-record", check: "EmitDoesNotModifyTheRecord"},
		{subject: "accepts-after-close", check: "EmitAfterCloseFails"},
		{subject: "second-close-fails", check: "CloseIsIdempotent"},
		{subject: "panics-on-close", check: "CloseIsIdempotent"},
		{subject: "batch-loses-records", check: "EmitBatchDelivers"},
		{subject: "racy", check: "ConcurrentEmit"},
		{subject: "hangs-on-flush", check: "FlushWithoutRecords"},
	}
	for _, tc := range tests {
		t.Run(tc.subject, func(t *testing.T) {
			t.Parallel()

			cmd := exec.Command(os.Args[0], "-test.run=^TestConformanceSubject$", "-test.v")
			cmd.Env = append(os.Environ(), subjectEnv+"="+tc.subject)
			out, err := cmd.CombinedOutput()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				t.Fatalf("the suite passed a sink that %s (err = %v)\n%s", tc.subject, err, out)
			}
			if want := "--- FAIL: TestConformanceSubject/" + tc.check; !strings.Contains(string(out), want) {
				t.Fatalf("output does not report %q\n%s", want, out)
			}
		})
	}
}

// TestConformanceSubject runs the suite against the broken sink named by
// subjectEnv. It is a helper for TestRunSinkConformanceCatchesBrokenSinks and
// does nothing in a normal test run.
func TestConformanceSubject(t *testing.T) {
	subject := os.Getenv(subjectEnv)
	if subject == "" {
		t.Skip("helper for TestRunSinkConformanceCatchesBrokenSinks")
	}
	streamtest.RunSinkConformance(t, func(testing.TB) streamtest.SinkHarness {
		s := &conformingSink{}
		h := streamtest.SinkHarness{Sink: s, Delivered: s.delivered, Timeout: 200 * time.Millisecond}
		switch subject {
		case "drops-on-flush":
			s.dropOnFlush = true
		case "redelivers-on-flush":
			s.redeliver = true
		case "mutates-record":
			s.mutate = true
		case "accepts-after-close":
			s.acceptAfterClose = true
		case "second-close-fails":
			s.failSecondClose = true
		case "panics-on-close":
			s.panicSecondClose = true
		case "batch-loses-records":
			h.Sink = &batchLosingSink{conformingSink: s}
		case "racy":
			h.Sink = &racySink{}
			h.Delivered = nil
			h.ConcurrentEmit = true
		case "hangs-on-flush":
			s.hangOnFlush = true
		default:
			t.Fatalf("unknown subject %q", subject)
		}
		return h
	})
}

// conformingSink buffers records until Flush and honours the whole
// contract unless one of its flags breaks a rule on purpose.
type conformingSink struct {
	mu        sync.Mutex
	buffered  []stream.Record
	flushed   []stream.Record
	closed    bool
	closeRuns int

	dropOnFlush, redeliver, mutate, acceptAfterClose bool
	failSecondClose, panicSecondClose, hangOnFlush   bool
}

func (s *conformingSink) Emit(r stream.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed && !s.acceptAfterClose {
		return errors.New("emit after close")
	}
	if s.mutate && r.Event != nil {
		r.Event.ContractID = "mutated"
	}
	s.buffered = append(s.buffered, r)
	return nil
}

func (s *conformingSink) Flush() error {
	if s.hangOnFlush {
		select {}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dropOnFlush {
		s.flushed = append(s.flushed, s.buffered...)
	}
	if !s.redeliver {
		s.buffered = nil
	}
	return nil
}

func (s *conformingSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeRuns++
	if s.closeRuns > 1 {
		if s.panicSecondClose {
			panic("close of closed sink")
		}
		if s.failSecondClose {
			return errors.New("already closed")
		}
	}
	s.closed = true
	return nil
}

func (s *conformingSink) delivered() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.flushed)
}

// batchLosingSink drops the last record of every batch.
type batchLosingSink struct{ *conformingSink }

func (s *batchLosingSink) EmitBatch(records []stream.Record) error {
	for i, r := range records {
		if i == len(records)-1 {
			break
		}
		if err := s.Emit(r); err != nil {
			return err
		}
	}
	return nil
}

// racySink counts without synchronisation, which the race detector reports
// under the concurrent check, and loses increments, which the count shows
// without it.
type racySink struct{ n int }

func (s *racySink) Emit(stream.Record) error {
	n := s.n
	time.Sleep(time.Microsecond)
	s.n = n + 1
	return nil
}

func (s *racySink) Flush() error {
	if s.n != 32 {
		return errors.New("lost concurrent emits")
	}
	return nil
}
