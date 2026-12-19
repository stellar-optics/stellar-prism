package stream_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/rpc"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// TestPoolDifferentRetentionNoFalseGap verifies Issue #414 acceptance criterion:
// two endpoints with different retention windows, cursor in the overlap that
// only one endpoint covers -> no gap is reported and all records are emitted.
func TestPoolDifferentRetentionNoFalseGap(t *testing.T) {
	t.Parallel()

	// Build events across ledgers 100..119 (20 events, 1 per ledger).
	allEvents := fakerpc.MakeEvents(100, 20)
	// Short-retention node only retains ledgers 110..119.
	shortNode := fakerpc.NewServer(allEvents[10:], fakerpc.WithPageLimit(5), fakerpc.WithRetention(110))
	// Long-retention node retains all ledgers 100..119.
	longNode := fakerpc.NewServer(allEvents, fakerpc.WithPageLimit(5), fakerpc.WithRetention(100))

	pool, err := rpc.NewPool(
		[]string{"https://short.example", "https://long.example"},
		rpc.WithPoolHealthInterval(0),
		rpc.WithPoolClientFactory(func(u string) rpc.Client {
			if u == "https://short.example" {
				return shortNode
			}
			return longNode
		}),
	)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })

	// Start with a cursor at ledger 102 (inside longNode's retention [100..119],
	// outside shortNode's retention [110..119]).
	startCursor := allEvents[2].ID
	src, err := stream.NewEventSource(pool, stream.EventQuery{
		StartLedger: 100,
		PageLimit:   5,
	})
	if err != nil {
		t.Fatalf("NewEventSource() error = %v", err)
	}

	sink := &collector{}
	tailer, tErr := stream.NewTailer(src, sink, stream.Options{
		StartCursor: startCursor,
		GapStrategy: stream.GapFail,
	})
	if tErr != nil {
		t.Fatal(tErr)
	}

	if err := tailer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v, want no gap because long-retention endpoint covers cursor", err)
	}

	// Expect events 3..19 (17 events after startCursor).
	wantIDs := make([]string, 0, len(allEvents)-3)
	for _, ev := range allEvents[3:] {
		wantIDs = append(wantIDs, ev.ID)
	}
	if !reflect.DeepEqual(sink.ids, wantIDs) {
		t.Errorf("emitted %d events (%v), want %d (%v)", len(sink.ids), sink.ids, len(wantIDs), wantIDs)
	}
}

// TestPoolReportsGapOnlyWhenNoHealthyEndpointRetainsCursor verifies that a real
// retention gap is still reported when every healthy endpoint has pruned past
// the cursor.
func TestPoolReportsGapOnlyWhenNoHealthyEndpointRetainsCursor(t *testing.T) {
	t.Parallel()

	allEvents := fakerpc.MakeEvents(100, 20)
	nodeA := fakerpc.NewServer(allEvents[12:], fakerpc.WithPageLimit(5), fakerpc.WithRetention(112))
	nodeB := fakerpc.NewServer(allEvents[10:], fakerpc.WithPageLimit(5), fakerpc.WithRetention(110))

	pool, err := rpc.NewPool(
		[]string{"https://a.example", "https://b.example"},
		rpc.WithPoolHealthInterval(0),
		rpc.WithPoolClientFactory(func(u string) rpc.Client {
			if u == "https://a.example" {
				return nodeA
			}
			return nodeB
		}),
	)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })

	src, err := stream.NewEventSource(pool, stream.EventQuery{
		StartLedger: 100,
		PageLimit:   5,
	})
	if err != nil {
		t.Fatalf("NewEventSource() error = %v", err)
	}

	sink := &collector{}
	tailer, tErr := stream.NewTailer(src, sink, stream.Options{
		StartCursor: allEvents[2].ID, // ledger 102, pruned by both nodes
		GapStrategy: stream.GapFail,
	})
	if tErr != nil {
		t.Fatal(tErr)
	}

	err = tailer.Run(context.Background())
	var gapErr *stream.GapError
	if !errors.As(err, &gapErr) {
		t.Fatalf("Run() error = %v, want *stream.GapError when no endpoint retains cursor", err)
	}
}

// TestPoolStreamOutputIdenticalOneVsThreeEndpoints verifies that streaming
// through a 1-endpoint pool and a 3-endpoint pool yields identical output.
func TestPoolStreamOutputIdenticalOneVsThreeEndpoints(t *testing.T) {
	t.Parallel()

	events := fakerpc.MakeEvents(200, 30)

	runWithURLs := func(urls []string) []string {
		servers := make(map[string]*fakerpc.Server, len(urls))
		for _, u := range urls {
			servers[u] = fakerpc.NewServer(events, fakerpc.WithPageLimit(7))
		}
		pool, err := rpc.NewPool(urls,
			rpc.WithPoolHealthInterval(0),
			rpc.WithPoolClientFactory(func(u string) rpc.Client {
				return servers[u]
			}),
		)
		if err != nil {
			t.Fatalf("NewPool() error = %v", err)
		}
		defer func() { _ = pool.Close() }()

		src, err := stream.NewEventSource(pool, stream.EventQuery{
			StartLedger: 200,
			PageLimit:   7,
		})
		if err != nil {
			t.Fatalf("NewEventSource() error = %v", err)
		}
		sink := &collector{}
		tailer, tErr := stream.NewTailer(src, sink, stream.Options{})
		if tErr != nil {
			t.Fatal(tErr)
		}
		if err := tailer.Run(context.Background()); err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		return sink.ids
	}

	one := runWithURLs([]string{"https://n1.example"})
	three := runWithURLs([]string{"https://n1.example", "https://n2.example", "https://n3.example"})

	if !reflect.DeepEqual(one, three) {
		t.Fatalf("stream output differs between 1 endpoint (%d) and 3 endpoints (%d)", len(one), len(three))
	}
	if len(one) != len(events) {
		t.Fatalf("emitted %d events, want %d", len(one), len(events))
	}
}
