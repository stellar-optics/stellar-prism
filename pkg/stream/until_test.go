package stream_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// ledgerSink records the ledger of every record it is given.
type ledgerSink struct {
	mu      sync.Mutex
	ledgers []uint32
}

func (s *ledgerSink) Emit(r stream.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ledgers = append(s.ledgers, r.Sequence)
	return nil
}

func (s *ledgerSink) Flush() error { return nil }

func (s *ledgerSink) got() []uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.ledgers)
}

// closeTime is when fakerpc.MakeEvents says ledger closed.
func closeTime(ledger uint32) time.Time {
	return time.Unix(int64(1700000000+ledger), 0).UTC()
}

func ledgerRange(from, to uint32) []uint32 {
	var out []uint32
	for l := from; l <= to; l++ {
		out = append(out, l)
	}
	return out
}

// TestTailerEndBoundsAreInclusive pins the end-bound semantics (#532): the
// bound ledger, or a ledger that closed exactly at the bound time, is
// emitted; the first record past it ends the run; and Stats says whether the
// range was exhausted or the stream merely caught up before reaching it.
// Events sit one per ledger in 100..109 and pages hold three, so bounds fall
// both inside a page and on a page edge. Each case also runs with a WAL,
// whose emit path applies the bounds separately.
func TestTailerEndBoundsAreInclusive(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		ledger   uint32
		until    time.Time
		follow   bool
		want     []uint32
		wantEnd  bool
		wantLast uint32
	}{
		{name: "ledger bound inside a page", ledger: 104, want: ledgerRange(100, 104), wantEnd: true, wantLast: 104},
		{name: "ledger bound on a page edge", ledger: 105, want: ledgerRange(100, 105), wantEnd: true, wantLast: 105},
		{name: "ledger bound on the first ledger", ledger: 100, want: []uint32{100}, wantEnd: true, wantLast: 100},
		{name: "ledger bound on the newest ledger", ledger: 109, want: ledgerRange(100, 109), wantEnd: true, wantLast: 109},
		{name: "ledger bound past the newest ledger", ledger: 150, want: ledgerRange(100, 109), wantEnd: false, wantLast: 109},
		{name: "time bound exactly at a close time", until: closeTime(104), want: ledgerRange(100, 104), wantEnd: true, wantLast: 104},
		{name: "time bound between two close times", until: closeTime(104).Add(-500 * time.Millisecond), want: ledgerRange(100, 103), wantEnd: true, wantLast: 103},
		{name: "time bound past the newest ledger", until: closeTime(150), want: ledgerRange(100, 109), wantEnd: false, wantLast: 109},
		{name: "follow stops at the bound instead of waiting", ledger: 104, follow: true, want: ledgerRange(100, 104), wantEnd: true, wantLast: 104},
	}

	for _, tc := range tests {
		for _, withWAL := range []bool{false, true} {
			name := tc.name
			if withWAL {
				name += " (wal)"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()

				srv := fakerpc.NewServer(fakerpc.MakeEvents(100, 10), fakerpc.WithPageLimit(3))
				src, err := stream.NewEventSource(srv, stream.EventQuery{StartLedger: 100, PageLimit: 3})
				if err != nil {
					t.Fatalf("NewEventSource() error = %v", err)
				}
				opts := stream.Options{
					UntilLedger: tc.ledger,
					UntilTime:   tc.until,
					Follow:      tc.follow,
					Clock:       newFakeClock(),
				}
				if withWAL {
					wal, err := stream.OpenWAL(t.TempDir())
					if err != nil {
						t.Fatalf("OpenWAL() error = %v", err)
					}
					opts.WAL = wal
				}
				sink := &ledgerSink{}
				tailer, err := stream.NewTailer(src, sink, opts)
				if err != nil {
					t.Fatalf("NewTailer() error = %v", err)
				}

				// A sleep budget, so a bound that is never honoured under
				// --follow fails the test instead of hanging it.
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if err := tailer.Run(ctx); err != nil {
					t.Fatalf("Run() error = %v", err)
				}
				if ctx.Err() != nil {
					t.Fatal("Run() only returned because the test's deadline passed")
				}

				if got := sink.got(); !slices.Equal(got, tc.want) {
					t.Errorf("emitted ledgers %v, want %v", got, tc.want)
				}
				stats := tailer.Stats()
				if stats.EndReached != tc.wantEnd {
					t.Errorf("Stats().EndReached = %v, want %v", stats.EndReached, tc.wantEnd)
				}
				if stats.LastLedger != tc.wantLast {
					t.Errorf("Stats().LastLedger = %d, want %d", stats.LastLedger, tc.wantLast)
				}
			})
		}
	}
}

// TestDrainerUntilBounds covers the parallel backfill's end bound: it is
// inclusive, and a bound past the newest ledger is capped there, with
// Until() reporting where the drain really stopped.
func TestDrainerUntilBounds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		until     uint32
		want      []uint32
		wantUntil uint32
	}{
		{name: "inside the retained range", until: 104, want: ledgerRange(100, 104), wantUntil: 104},
		{name: "on the newest ledger", until: 109, want: ledgerRange(100, 109), wantUntil: 109},
		{name: "past the newest ledger is capped", until: 150, want: ledgerRange(100, 109), wantUntil: 109},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			srv := fakerpc.NewServer(fakerpc.MakeEvents(100, 10), fakerpc.WithPageLimit(3))
			sink := &ledgerSink{}
			d, err := stream.NewDrainer(stream.DrainerConfig{
				NewSource: eventFactory(srv, 3),
				Sink:      sink,
				From:      100,
				Until:     tc.until,
				Workers:   3,
				Clock:     noWaitClock{},
			})
			if err != nil {
				t.Fatalf("NewDrainer() error = %v", err)
			}
			if _, err := d.Run(context.Background()); err != nil {
				t.Fatalf("Run() error = %v", err)
			}
			if got := sink.got(); !slices.Equal(got, tc.want) {
				t.Errorf("drained ledgers %v, want %v", got, tc.want)
			}
			if got := d.Until(); got != tc.wantUntil {
				t.Errorf("Until() = %d, want %d", got, tc.wantUntil)
			}
		})
	}
}
