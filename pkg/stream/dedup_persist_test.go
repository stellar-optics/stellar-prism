package stream_test

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func TestDedupSnapshotReturnsNewestKeysOldestFirst(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		capacity int
		keys     []string
		max      int
		want     []string
	}{
		{name: "empty window", capacity: 3, keys: nil, max: 0, want: nil},
		{name: "disabled window", capacity: 0, keys: []string{"a"}, max: 0, want: nil},
		{name: "partly filled", capacity: 4, keys: []string{"a", "b"}, max: 0, want: []string{"a", "b"}},
		{name: "wrapped ring", capacity: 3, keys: []string{"a", "b", "c", "d", "e"}, max: 0, want: []string{"c", "d", "e"}},
		{name: "bounded by max", capacity: 5, keys: []string{"a", "b", "c", "d"}, max: 2, want: []string{"c", "d"}},
		{name: "bounded across the wrap", capacity: 3, keys: []string{"a", "b", "c", "d"}, max: 2, want: []string{"c", "d"}},
		{name: "max above length", capacity: 3, keys: []string{"a"}, max: 10, want: []string{"a"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			dedup := stream.NewDedup(tc.capacity)
			for _, key := range tc.keys {
				dedup.Allow(key)
			}
			if got := dedup.Snapshot(tc.max); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("Snapshot(%d) = %v, want %v", tc.max, got, tc.want)
			}
		})
	}
}

func TestDedupRestoreRoundTripsASnapshot(t *testing.T) {
	t.Parallel()

	saved := stream.NewDedup(4)
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		saved.Allow(key)
	}
	saved.Allow("e") // one drop, which must not travel with the snapshot

	restored := stream.NewDedup(4)
	restored.Restore(saved.Snapshot(0))

	if got, want := restored.Snapshot(0), []string{"b", "c", "d", "e"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("restored window = %v, want %v", got, want)
	}
	if restored.Dropped() != 0 {
		t.Errorf("Dropped() = %d after Restore, want 0", restored.Dropped())
	}
	if restored.Allow("c") {
		t.Error("Allow(c) = true for a restored key, want it suppressed")
	}
	// Restoring into a smaller window keeps only the newest keys, in order.
	small := stream.NewDedup(2)
	small.Restore(saved.Snapshot(0))
	if got, want := small.Snapshot(0), []string{"d", "e"}; !reflect.DeepEqual(got, want) {
		t.Errorf("window restored into capacity 2 = %v, want %v", got, want)
	}
}

// TestDedupSinkForgetsRecordsTheInnerSinkRefused guards the rule that makes
// persisting the window safe: a fingerprint is only remembered once the
// record was accepted, so a refused record is not later dropped as a
// duplicate of something that was never delivered.
func TestDedupSinkForgetsRecordsTheInnerSinkRefused(t *testing.T) {
	t.Parallel()

	refuse := true
	var emitted []string
	inner := stream.SinkFunc(func(r stream.Record) error {
		if refuse {
			return errors.New("downstream unavailable")
		}
		emitted = append(emitted, r.ID)
		return nil
	})
	sink := stream.NewDedupSink(inner, 4)
	event := stream.Record{ID: "0000000001", Kind: stream.KindEvent, Event: &stream.Event{}}

	if err := sink.Emit(event); err == nil {
		t.Fatal("Emit() error = nil, want the inner sink's refusal")
	}
	if got := sink.Window().Snapshot(0); len(got) != 0 {
		t.Fatalf("window = %v after a refused record, want it empty", got)
	}

	refuse = false
	if err := sink.Emit(event); err != nil {
		t.Fatalf("Emit() retry error = %v", err)
	}
	if len(emitted) != 1 {
		t.Fatalf("emitted %v, want the retried record delivered", emitted)
	}
	if sink.Dropped() != 0 {
		t.Errorf("Dropped() = %d, want 0: the retry is not a duplicate", sink.Dropped())
	}
}

func TestDedupSinkBatchForgetsARefusedBatch(t *testing.T) {
	t.Parallel()

	inner := &refusingBatchSink{refuse: true}
	sink := stream.NewDedupSink(inner, 4)
	batch := []stream.Record{
		{ID: "1", Kind: stream.KindEvent, Event: &stream.Event{}},
		{ID: "2", Kind: stream.KindEvent, Event: &stream.Event{}},
	}
	if err := sink.EmitBatch(batch); err == nil {
		t.Fatal("EmitBatch() error = nil, want the refusal")
	}
	inner.refuse = false
	if err := sink.EmitBatch(batch); err != nil {
		t.Fatalf("EmitBatch() retry error = %v", err)
	}
	if got := len(inner.delivered); got != 2 {
		t.Errorf("delivered %d records on retry, want 2", got)
	}
}

type refusingBatchSink struct {
	refuse    bool
	delivered []stream.Record
}

func (s *refusingBatchSink) Emit(r stream.Record) error {
	return s.EmitBatch([]stream.Record{r})
}

func (s *refusingBatchSink) EmitBatch(records []stream.Record) error {
	if s.refuse {
		return errors.New("refused")
	}
	s.delivered = append(s.delivered, records...)
	return nil
}

func (*refusingBatchSink) Flush() error { return nil }

// cursorSource replays a fixed script of batches and accepts its own
// cursors, so a state file it wrote can be resumed from.
type cursorSource struct {
	batches []stream.Batch
	calls   int
}

func (*cursorSource) Name() string { return "events" }

func (s *cursorSource) Fetch(context.Context, string) (stream.Batch, error) {
	if s.calls >= len(s.batches) {
		return stream.Batch{}, nil
	}
	b := s.batches[s.calls]
	s.calls++
	return b, nil
}

func (*cursorSource) CursorLedger(cursor string) (uint32, bool) { return 1, cursor != "" }

// contentEvent is an event without an ID, so only the sink's window — not
// the tailer's high-water mark — can recognise a replay of it.
func contentEvent(value string) stream.Record {
	return stream.Record{
		Sequence: 1,
		Kind:     stream.KindEvent,
		Event:    &stream.Event{ContractID: "C1", TxHash: "abc", TopicXDR: []string{"AAAA"}, ValueXDR: value},
	}
}

// runWithState runs one process lifetime: a fresh tailer and a fresh,
// empty dedup window over the shared state file. It returns what reached
// the output, by record ID or, for ID-less records, by value.
func runWithState(t *testing.T, path string, persist int, batches ...stream.Batch) []string {
	t.Helper()

	var emitted []string
	out := stream.NewDedupSink(stream.SinkFunc(func(r stream.Record) error {
		if r.ID != "" {
			emitted = append(emitted, r.ID)
		} else {
			emitted = append(emitted, r.Event.ValueXDR)
		}
		return nil
	}), 16)
	tailer, err := stream.NewTailer(&cursorSource{batches: batches}, out, stream.Options{
		State:        mustOpenState(t, path),
		DedupWindow:  out.Window(),
		DedupPersist: persist,
	})
	if err != nil {
		t.Fatalf("NewTailer() error = %v", err)
	}
	if err := tailer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	return emitted
}

func idEvent(id string, ledger uint32) stream.Record {
	return stream.Record{ID: id, Sequence: ledger, Kind: stream.KindEvent, Event: &stream.Event{ContractID: "C1"}}
}

func TestTailerPersistsABoundedDedupWindow(t *testing.T) {
	t.Parallel()

	records := []stream.Record{
		idEvent("0000000001-1", 1), idEvent("0000000001-2", 1),
		idEvent("0000000002-1", 2), idEvent("0000000002-2", 2),
		idEvent("0000000003-1", 3),
	}
	keys := func(rs ...stream.Record) []string {
		out := make([]string, len(rs))
		for i, r := range rs {
			out[i] = stream.EventKey(r)
		}
		return out
	}
	tests := []struct {
		name    string
		persist int
		want    []string
	}{
		{name: "everything fits", persist: stream.DefaultDedupPersist, want: keys(records...)},
		{name: "bounded to the newest", persist: 2, want: keys(records[3], records[4])},
		{name: "disabled", persist: 0, want: nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "prism.state.json")
			runWithState(t, path, tc.persist, stream.Batch{Records: records, NextCursor: "cursor-1"})

			saved, err := mustOpenState(t, path).Load()
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if saved.Source == "" {
				t.Fatal("the run saved no position")
			}
			if !reflect.DeepEqual(saved.DedupWindow, tc.want) {
				t.Errorf("persisted window = %v, want %v", saved.DedupWindow, tc.want)
			}
		})
	}
}

func TestTailerRestoresTheDedupWindowAtStartup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		window []string
		want   []string
	}{
		// The previous run checkpointed after delivering a and b; the
		// restart replays them, and the reloaded window recognises both.
		{
			name:   "persisted window",
			window: []string{stream.EventKey(contentEvent("a")), stream.EventKey(contentEvent("b"))},
			want:   []string{"c"},
		},
		// A window bounded to the newest key protects only that record.
		{
			name:   "bounded window",
			window: []string{stream.EventKey(contentEvent("b"))},
			want:   []string{"a", "c"},
		},
		// Without a persisted window the replay is re-emitted: the
		// behaviour this change exists to prevent.
		{name: "no window", window: nil, want: []string{"a", "b", "c"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "prism.state.json")
			// The records carry no IDs, so the tailer's high-water mark
			// cannot hide the replay: only the window can.
			if err := mustOpenState(t, path).Save(stream.State{
				Source: "events", PagingToken: "cursor-1", DedupWindow: tc.window,
			}); err != nil {
				t.Fatalf("Save() error = %v", err)
			}
			got := runWithState(t, path, stream.DefaultDedupPersist, stream.Batch{
				Records:    []stream.Record{contentEvent("a"), contentEvent("b"), contentEvent("c")},
				NextCursor: "cursor-2",
			})
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("restarted run emitted %v, want %v", got, tc.want)
			}
		})
	}
}

func mustOpenState(t *testing.T, path string) *stream.StateFile {
	t.Helper()
	state, err := stream.OpenStateFile(path)
	if err != nil {
		t.Fatalf("OpenStateFile() error = %v", err)
	}
	return state
}

func TestStateFileRewindClearsTheDedupWindow(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "prism.state.json")
	state := mustOpenState(t, path)
	if err := state.Save(stream.State{
		Source: "events", Ledger: 10, PagingToken: "p", LastID: "l",
		DedupWindow: []string{"event:id:1"},
	}); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	if _, err := state.Rewind(5); err != nil {
		t.Fatalf("Rewind() error = %v", err)
	}
	got, err := state.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if len(got.DedupWindow) != 0 {
		t.Errorf("DedupWindow = %v after a rewind, want it cleared so the replay is emitted", got.DedupWindow)
	}
}

// scriptedState returns a different State on each Load, standing in for a
// state file another leader keeps writing while this instance waits.
type scriptedState struct {
	mu    sync.Mutex
	loads []stream.State
	saved []stream.State
}

func (s *scriptedState) Load() (stream.State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.loads) == 0 {
		return stream.State{}, nil
	}
	st := s.loads[0]
	if len(s.loads) > 1 {
		s.loads = s.loads[1:]
	}
	return st, nil
}

func (s *scriptedState) Save(st stream.State) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saved = append(s.saved, st)
	return nil
}

// TestTailerReloadsDedupWindowOnTakeover covers failover: the standby read
// the state when it started, long before the leader's last checkpoint, so
// the window has to be reloaded at the moment this instance takes over.
func TestTailerReloadsDedupWindowOnTakeover(t *testing.T) {
	t.Parallel()

	replayed := contentEvent("before-checkpoint")
	key := stream.EventKey(replayed)
	state := &scriptedState{loads: []stream.State{
		{}, // at startup: the leader has not checkpointed yet
		{Source: "events", PagingToken: "cursor-1", Cursor: "cursor-1", DedupWindow: []string{key}},
	}}

	election := newElection(t, filepath.Join(t.TempDir(), "prism.lock"), stream.RealClock{})
	defer func() { _ = election.Close() }()

	var emitted []string
	out := stream.NewDedupSink(stream.SinkFunc(func(r stream.Record) error {
		emitted = append(emitted, r.Event.ValueXDR)
		return nil
	}), 16)
	src := &cursorSource{batches: []stream.Batch{{
		Records:    []stream.Record{replayed, contentEvent("after-checkpoint")},
		NextCursor: "cursor-2",
	}}}
	tailer, err := stream.NewTailer(src, out, stream.Options{
		State:        state,
		Leader:       election,
		DedupWindow:  out.Window(),
		DedupPersist: stream.DefaultDedupPersist,
	})
	if err != nil {
		t.Fatalf("NewTailer() error = %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := tailer.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if !reflect.DeepEqual(emitted, []string{"after-checkpoint"}) {
		t.Errorf("emitted %v, want only the record after the previous leader's checkpoint", emitted)
	}
}
