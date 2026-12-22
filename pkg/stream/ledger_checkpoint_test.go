package stream_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// recordingState is an in-memory StateStore that keeps every save, so a
// test can see exactly where checkpoints were taken.
type recordingState struct{ saves []stream.State }

func (s *recordingState) Load() (stream.State, error) {
	if len(s.saves) == 0 {
		return stream.State{}, nil
	}
	return s.saves[len(s.saves)-1], nil
}

func (s *recordingState) Save(st stream.State) error {
	s.saves = append(s.saves, st)
	return nil
}

// tickingSink buffers records like a batching sink and advances the clock by
// step on every Emit, so a test controls how much time a ledger takes.
type tickingSink struct {
	bufferedSink
	clock *fakeClock
	step  time.Duration
}

func (s *tickingSink) Emit(r stream.Record) error {
	s.clock.now = s.clock.now.Add(s.step)
	return s.bufferedSink.Emit(r)
}

// TestCheckpointModesCommitAtTheirBoundaries pins down where each checkpoint
// mode commits the position: "page" at the page boundary, "ledger" at every
// ledger boundary as well (grouped by CheckpointBatch), "record" after every
// record. Each commit names the last record it covers, and the sink must have
// flushed that record first.
//
// The reorder buffer holds ledger 103 back at the page boundary, because the
// next page could still add to it; it is released when the run ends, which
// commits once more. A commit that repeats the previous position is not a new
// checkpoint, so consecutive repeats are folded.
func TestCheckpointModesCommitAtTheirBoundaries(t *testing.T) {
	t.Parallel()

	ids := checkpointIDs()
	last := func(ledger int) string { return ids[ledger][len(ids[ledger])-1] }
	var every []string
	for _, l := range ids {
		every = append(every, l...)
	}

	tests := []struct {
		name  string
		mode  string
		batch time.Duration
		step  time.Duration
		// want is the LastID of every save, in order.
		want []string
	}{
		{name: "default is page", mode: "", want: []string{last(2), last(3)}},
		{name: "page", mode: stream.CheckpointModePage, want: []string{last(2), last(3)}},
		{
			name: "ledger commits every boundary",
			mode: stream.CheckpointModeLedger,
			want: []string{last(0), last(1), last(2), last(3)},
		},
		{
			// 100ms a record against a 250ms window: ledger 100 ends at
			// 300ms and is committed; ledger 101 ends 200ms later, inside
			// the window, so it rides along with ledger 102, committed at
			// 900ms; the page boundary commits ledger 103.
			name:  "ledger groups boundaries inside the batch window",
			mode:  stream.CheckpointModeLedger,
			batch: 250 * time.Millisecond,
			step:  100 * time.Millisecond,
			want:  []string{last(0), last(2), last(3)},
		},
		{
			name:  "a window longer than the page leaves only the page boundary",
			mode:  stream.CheckpointModeLedger,
			batch: time.Hour,
			step:  100 * time.Millisecond,
			want:  []string{last(2), last(3)},
		},
		{name: "record", mode: stream.CheckpointModeRecord, want: every},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clock := newFakeClock()
			state := &recordingState{}
			sink := &tickingSink{clock: clock, step: tt.step}
			var flushedAtSave []int
			tailer, err := stream.NewTailer(checkpointSource(t), sink, stream.Options{
				State:           &flushCheckingState{state: state, sink: &sink.bufferedSink, flushed: &flushedAtSave},
				Clock:           clock,
				CheckpointMode:  tt.mode,
				CheckpointBatch: tt.batch,
			})
			if err != nil {
				t.Fatalf("NewTailer() error = %v", err)
			}
			if err := tailer.Run(context.Background()); err != nil {
				t.Fatalf("Run() error = %v", err)
			}

			var got []string
			for _, st := range state.saves {
				if len(got) == 0 || got[len(got)-1] != st.LastID {
					got = append(got, st.LastID)
				}
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("checkpoints at %v\nwant           %v", got, tt.want)
			}
			for i, st := range state.saves {
				// The sink had flushed everything up to the checkpoint
				// before it was committed.
				if n := flushedAtSave[i]; n == 0 || sink.flushed[n-1] < st.LastID {
					t.Errorf("checkpoint %d at %s was committed before the sink flushed it", i, st.LastID)
				}
				wantMode := tt.mode
				if wantMode == "" {
					wantMode = stream.CheckpointModePage
				}
				if st.CheckpointMode != wantMode {
					t.Errorf("checkpoint %d records mode %q, want %q", i, st.CheckpointMode, wantMode)
				}
			}
			if len(sink.flushed) != len(every) {
				t.Errorf("flushed %d records, want %d", len(sink.flushed), len(every))
			}
		})
	}
}

// flushCheckingState notes how many records the sink had flushed at each
// save, so a test can prove checkpoints are flush-aligned.
type flushCheckingState struct {
	state   *recordingState
	sink    *bufferedSink
	flushed *[]int
}

func (s *flushCheckingState) Load() (stream.State, error) { return s.state.Load() }

func (s *flushCheckingState) Save(st stream.State) error {
	*s.flushed = append(*s.flushed, len(s.sink.flushed))
	return s.state.Save(st)
}

func TestOptionsRejectNegativeCheckpointBatch(t *testing.T) {
	t.Parallel()

	err := stream.Options{CheckpointBatch: -time.Second}.Validate()
	if err == nil || !strings.Contains(err.Error(), "checkpoint batch") {
		t.Fatalf("Validate() error = %v, want a rejection of the negative batch window", err)
	}
}

// crashHelperEnv turns the test binary into the process that crashes for
// TestCheckpointModesBoundTheReplayAfterACrash:
// "<state file>|<flushed output>|<mode>|<ID to crash at>".
const crashHelperEnv = "PRISM_CHECKPOINT_CRASH_HELPER"

// crashHelperExit is the exit status of a deliberate crash.
const crashHelperExit = 3

// crashingSink buffers records until Flush, which appends them to a file and
// syncs it, as a batching sink would deliver them. Asked to emit the record
// it was told to crash at, it kills the process on the spot: no deferred
// function, flush or checkpoint runs, and its buffer is lost.
type crashingSink struct {
	out     string
	crashAt string
	pending []string
}

func (s *crashingSink) Emit(r stream.Record) error {
	if r.ID == s.crashAt {
		os.Exit(crashHelperExit)
	}
	s.pending = append(s.pending, r.ID)
	return nil
}

func (s *crashingSink) Flush() error {
	f, err := os.OpenFile(s.out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	for _, id := range s.pending {
		if _, err := fmt.Fprintln(f, id); err != nil {
			return errors.Join(err, f.Close())
		}
	}
	s.pending = nil
	return errors.Join(f.Sync(), f.Close())
}

// TestCheckpointCrashHelper is not a test of its own. Re-executed with
// crashHelperEnv set, the binary streams checkpointLedgers into a
// crashingSink with a state file, and dies at the record it was given.
func TestCheckpointCrashHelper(t *testing.T) {
	spec := os.Getenv(crashHelperEnv)
	if spec == "" {
		t.Skip("helper process only")
	}
	parts := strings.Split(spec, "|")
	if len(parts) != 4 {
		t.Fatalf("bad helper spec %q", spec)
	}
	state, err := stream.OpenStateFile(parts[0])
	if err != nil {
		t.Fatal(err)
	}
	tailer, err := stream.NewTailer(checkpointSource(t), &crashingSink{out: parts[1], crashAt: parts[3]}, stream.Options{
		State:          state,
		Clock:          newFakeClock(),
		CheckpointMode: parts[2],
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := tailer.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Fatalf("the stream finished without reaching %s", parts[3])
}

// TestCheckpointModesBoundTheReplayAfterACrash kills a real process while it
// streams and restarts the stream from the state file it left behind.
//
// Nothing may be lost: every record is either in the crashed run's flushed
// output or delivered by the restart. And the restart may only replay what
// the mode allows. Killed inside ledger 102, after two of its four records
// were delivered, "page" mode replays the whole page so far, "ledger" mode
// only the ledger in progress, and "record" mode nothing.
//
// Killed at ledger 103's record, which the reorder buffer held back past the
// page boundary, no mode may have committed a position beyond it.
func TestCheckpointModesBoundTheReplayAfterACrash(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns subprocesses")
	}
	t.Parallel()

	ids := checkpointIDs()
	var all []string
	for _, l := range ids {
		all = append(all, l...)
	}
	midLedger := ids[2][2] // the third record of ledger 102
	held := ids[3][0]      // ledger 103, released only after the page boundary

	tests := []struct {
		name    string
		mode    string
		crashAt string
		// replayed is what the restart re-delivers of what the crashed
		// run had already handed to its sink.
		replayed []string
	}{
		{name: "page mid-ledger", mode: stream.CheckpointModePage, crashAt: midLedger, replayed: all[:slices.Index(all, midLedger)]},
		{name: "ledger mid-ledger", mode: stream.CheckpointModeLedger, crashAt: midLedger, replayed: ids[2][:2]},
		{name: "record mid-ledger", mode: stream.CheckpointModeRecord, crashAt: midLedger, replayed: nil},
		{name: "page at a held record", mode: stream.CheckpointModePage, crashAt: held, replayed: nil},
		{name: "ledger at a held record", mode: stream.CheckpointModeLedger, crashAt: held, replayed: nil},
		{name: "record at a held record", mode: stream.CheckpointModeRecord, crashAt: held, replayed: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			delivered := all[:slices.Index(all, tt.crashAt)]

			dir := t.TempDir()
			statePath := filepath.Join(dir, "state.json")
			outPath := filepath.Join(dir, "flushed.txt")
			cmd := exec.Command(os.Args[0], "-test.run=^TestCheckpointCrashHelper$", "-test.count=1")
			cmd.Env = append(os.Environ(), fmt.Sprintf("%s=%s|%s|%s|%s", crashHelperEnv, statePath, outPath, tt.mode, tt.crashAt))
			cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
			err := cmd.Run()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != crashHelperExit {
				t.Fatalf("crashing run ended with %v, want exit status %d", err, crashHelperExit)
			}
			flushed := readLines(t, outPath)

			state, err := stream.OpenStateFile(statePath)
			if err != nil {
				t.Fatalf("OpenStateFile() after the crash error = %v", err)
			}
			restart := &collector{}
			tailer, err := stream.NewTailer(checkpointSource(t), restart, stream.Options{
				State:          state,
				Clock:          newFakeClock(),
				CheckpointMode: tt.mode,
			})
			if err != nil {
				t.Fatalf("NewTailer() error = %v", err)
			}
			if err := tailer.Run(context.Background()); err != nil {
				t.Fatalf("restart Run() error = %v", err)
			}

			var replayed []string
			for _, id := range restart.ids {
				if slices.Contains(delivered, id) {
					replayed = append(replayed, id)
				}
			}
			if !reflect.DeepEqual(replayed, tt.replayed) {
				t.Errorf("the restart replayed %v\nwant                  %v", replayed, tt.replayed)
			}
			for _, id := range all {
				if !slices.Contains(flushed, id) && !slices.Contains(restart.ids, id) {
					t.Errorf("record %s was lost: neither flushed before the crash nor delivered after it", id)
				}
			}
		})
	}
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return lines
}
