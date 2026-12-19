package stream_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/strkey"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/rpc"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

type staticWatchlist struct {
	ids []string
}

func (w staticWatchlist) ContractIDs() []string { return w.ids }

func makeContractIDs(n int) []string {
	ids := make([]string, n)
	for i := range n {
		var raw [32]byte
		raw[0] = byte(i >> 8)
		raw[1] = byte(i & 0xff)
		raw[31] = 1
		id, err := strkey.Encode(strkey.VersionByteContract, raw[:])
		if err != nil {
			panic(err)
		}
		ids[i] = id
	}
	return ids
}

type batchSpyClient struct {
	rpc.Client
	singleCalls atomic.Int32
	batchCalls  atomic.Int32
	lastBatchN  atomic.Int32
}

func (c *batchSpyClient) GetEvents(ctx context.Context, req protocol.GetEventsRequest) (protocol.GetEventsResponse, error) {
	c.singleCalls.Add(1)
	return c.Client.GetEvents(ctx, req)
}

func (c *batchSpyClient) GetEventsBatch(ctx context.Context, reqs []protocol.GetEventsRequest) ([]protocol.GetEventsResponse, error) {
	c.batchCalls.Add(1)
	c.lastBatchN.Store(int32(len(reqs)))
	return c.Client.GetEventsBatch(ctx, reqs)
}

// TestEventSourceMultiGroupUsesGetEventsBatch verifies that a multi-group
// watchlist poll calls GetEventsBatch once instead of issuing sequential
// GetEvents calls.
func TestEventSourceMultiGroupUsesGetEventsBatch(t *testing.T) {
	t.Parallel()

	ids := makeContractIDs(12) // 3 groups of up to 5 contracts
	srv := fakerpc.NewServer(fakerpc.MakeEvents(100, 5), fakerpc.WithPageLimit(10))
	spy := &batchSpyClient{Client: srv}

	src, err := stream.NewEventSource(spy, stream.EventQuery{
		Watchlist:   staticWatchlist{ids: ids},
		StartLedger: 100,
		PageLimit:   10,
	})
	if err != nil {
		t.Fatalf("NewEventSource() error = %v", err)
	}

	if _, err := src.Fetch(context.Background(), ""); err != nil {
		t.Fatalf("Fetch() error = %v", err)
	}

	if got := spy.singleCalls.Load(); got != 0 {
		t.Errorf("GetEvents called %d times, want 0 for multi-group fetch", got)
	}
	if got := spy.batchCalls.Load(); got != 1 {
		t.Errorf("GetEventsBatch called %d times, want 1", got)
	}
	if got := spy.lastBatchN.Load(); got != 3 {
		t.Errorf("GetEventsBatch received %d requests, want 3 groups", got)
	}
}

// TestEventSourceMultiGroupMergeDoesNotDropEventsAcrossPages verifies the
// multi-group merge fix: when group 1 hits PageLimit early (e.g. ledger 102)
// while group 2 is sparse and reaches ledger 110, records beyond group 1's
// cursor are held back for the next page so the tailer's high-water mark never
// jumps ahead and drops group 1's remaining events.
func TestEventSourceMultiGroupMergeDoesNotDropEventsAcrossPages(t *testing.T) {
	t.Parallel()

	ids := makeContractIDs(6) // 2 groups: ids[0:5] and ids[5:6]
	all := fakerpc.MakeEvents(100, 10)
	// Assign ledgers 100..108 to group 1 (ids[0]), and ledger 109 to group 2 (ids[5]).
	// Also put an event at ledger 101 in group 2 to interleave both groups.
	for i := range all {
		if i == 1 || i == 9 {
			all[i].ContractID = ids[5]
		} else {
			all[i].ContractID = ids[0]
		}
	}

	srv := fakerpc.NewServer(all, fakerpc.WithPageLimit(3))
	src, err := stream.NewEventSource(srv, stream.EventQuery{
		Watchlist:   staticWatchlist{ids: ids},
		StartLedger: 100,
		PageLimit:   3,
	})
	if err != nil {
		t.Fatalf("NewEventSource() error = %v", err)
	}

	sink := &collector{}
	tailer, tErr := stream.NewTailer(src, sink, stream.Options{})
	if tErr != nil {
		t.Fatalf("NewTailer() error = %v", tErr)
	}
	if err := tailer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	want := make([]string, len(all))
	for i, ev := range all {
		want[i] = ev.ID
	}
	if !reflect.DeepEqual(sink.ids, want) {
		t.Fatalf("emitted %d events (%v), want all %d events (%v) with zero drops",
			len(sink.ids), sink.ids, len(want), want)
	}
}

// BenchmarkWatchlist50ContractsPoll compares a 50-contract (10-group) watchlist
// poll over a 20ms-RTT fake HTTP server using JSON-RPC 2.0 batching versus
// sequential single requests.
func BenchmarkWatchlist50ContractsPoll(b *testing.B) {
	const rtt = 20 * time.Millisecond
	ids := makeContractIDs(50) // 10 groups of 5 contracts

	newRTTServer := func(supportBatch bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(rtt)
			body, _ := io.ReadAll(r.Body)
			trimmed := strings.TrimSpace(string(body))
			if strings.HasPrefix(trimmed, "[") {
				if !supportBatch {
					http.Error(w, "batch unsupported", http.StatusBadRequest)
					return
				}
				var reqs []struct {
					ID int `json:"id"`
				}
				_ = json.Unmarshal(body, &reqs)
				type batchResp struct {
					JSONRPC string                     `json:"jsonrpc"`
					ID      int                        `json:"id"`
					Result  protocol.GetEventsResponse `json:"result"`
				}
				out := make([]batchResp, len(reqs))
				for i, req := range reqs {
					out[i] = batchResp{
						JSONRPC: "2.0",
						ID:      req.ID,
						Result:  protocol.GetEventsResponse{LatestLedger: 1000, OldestLedger: 900},
					}
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(out)
				return
			}
			var single struct {
				ID any `json:"id"`
			}
			_ = json.Unmarshal(body, &single)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      single.ID,
				"result":  protocol.GetEventsResponse{LatestLedger: 1000, OldestLedger: 900},
			})
		}))
	}

	b.Run("batched", func(b *testing.B) {
		srv := newRTTServer(true)
		defer srv.Close()
		client := rpc.New(srv.URL, 5*time.Second)
		defer func() { _ = client.Close() }()
		src, err := stream.NewEventSource(client, stream.EventQuery{
			Watchlist:   staticWatchlist{ids: ids},
			StartLedger: 950,
			PageLimit:   10,
		})
		if err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for range b.N {
			if _, err := src.Fetch(context.Background(), ""); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("sequential", func(b *testing.B) {
		srv := newRTTServer(false)
		defer srv.Close()
		client := rpc.New(srv.URL, 5*time.Second)
		defer func() { _ = client.Close() }()
		src, err := stream.NewEventSource(client, stream.EventQuery{
			Watchlist:   staticWatchlist{ids: ids},
			StartLedger: 950,
			PageLimit:   10,
		})
		if err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for range b.N {
			if _, err := src.Fetch(context.Background(), ""); err != nil {
				b.Fatal(err)
			}
		}
	})
}
