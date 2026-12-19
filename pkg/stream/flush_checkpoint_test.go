package stream_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// bufferedSink holds every emitted record in memory until Flush is called, like
// a batching webhook or cloud sink. Flush can be made to fail to simulate a
// crash before the buffered records are delivered.
type bufferedSink struct {
	pending  []stream.Record
	flushed  []string
	flushErr error
	flushes  int
}

func (s *bufferedSink) Emit(r stream.Record) error {
	s.pending = append(s.pending, r)
	return nil
}

func (s *bufferedSink) Flush() error {
	s.flushes++
	if s.flushErr != nil {
		return s.flushErr
	}
	for _, r := range s.pending {
		s.flushed = append(s.flushed, r.ID)
	}
	s.pending = nil
	return nil
}

func newCheckpointTestSource(t *testing.T, events int, pageLimit uint) *stream.EventSource {
	t.Helper()
	srv := fakerpc.NewServer(fakerpc.MakeEvents(100, events), fakerpc.WithPageLimit(int(pageLimit)))
	src, err := stream.NewEventSource(srv, stream.EventQuery{StartLedger: 100, PageLimit: pageLimit})
	if err != nil {
		t.Fatalf("NewEventSource() error = %v", err)
	}
	return src
}

// TestFlushAlignedCheckpointReplaysBufferedRecordsOnRestart proves a crash
// before a buffered sink flushes does not advance the durable position: the
// restarted run resumes from the last flushed record and re-emits the records
// that were still buffered.
func TestFlushAlignedCheckpointReplaysBufferedRecordsOnRestart(t *testing.T) {
	t.Parallel()

	state, err := stream.OpenStateFile(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatalf("OpenStateFile() error = %v", err)
	}
	sink1 := &bufferedSink{flushErr: errors.New("crash before flush")}
	t1, t1Err := stream.NewTailer(newCheckpointTestSource(t, 10, 5), sink1, stream.Options{
		State: state,
		Clock: newFakeClock(),
	})
	if t1Err != nil {
		t.Fatal(t1Err)
	}
	runErr := t1.Run(context.Background())
	if runErr == nil {
		t.Fatal("Run() error = nil, want the simulated crash before flush")
	}
	if len(sink1.flushed) != 0 {
		t.Fatalf("flushed %d records during the crash, want 0", len(sink1.flushed))
	}
	if got := state.FsyncCount(); got != 0 {
		t.Fatalf("StateFile did %d fsyncs before a successful flush, want 0", got)
	}

	sink2 := &bufferedSink{}
	t2, t2Err := stream.NewTailer(newCheckpointTestSource(t, 10, 5), sink2, stream.Options{
		State: state,
		Clock: newFakeClock(),
	})
	if t2Err != nil {
		t.Fatal(t2Err)
	}
	if err := t2.Run(context.Background()); err != nil {
		t.Fatalf("restart Run() error = %v", err)
	}
	if len(sink2.flushed) != 10 {
		t.Fatalf("restart flushed %d records, want all 10 buffered records re-emitted", len(sink2.flushed))
	}
}

// TestCheckpointFrequencyBoundedByFlushes checks that a buffering sink gets
// far fewer state saves than emitted records: one per flushed page, not one
// per record.
func TestCheckpointFrequencyBoundedByFlushes(t *testing.T) {
	t.Parallel()

	state, err := stream.OpenStateFile(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatalf("OpenStateFile() error = %v", err)
	}
	sink := &bufferedSink{}
	t3, t3Err := stream.NewTailer(newCheckpointTestSource(t, 20, 5), sink, stream.Options{
		State: state,
		Clock: newFakeClock(),
	})
	if t3Err != nil {
		t.Fatal(t3Err)
	}
	if err := t3.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(sink.flushed) != 20 {
		t.Fatalf("flushed %d records, want 20", len(sink.flushed))
	}
	// One page save = file sync + directory sync = 2 fsyncs; 4 pages
	// (plus the final page boundary) is far below one save per record.
	if fsyncs := state.FsyncCount(); fsyncs > 20 {
		t.Fatalf("StateFile did %d fsyncs for 20 records, want one checkpoint per flush", fsyncs)
	}
}
