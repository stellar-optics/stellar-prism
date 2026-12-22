package stream_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// checkpointLedgers is the stream the checkpoint tests follow: ten events
// over four ledgers, all in one page, so that "page" mode has no checkpoint
// to take before the page ends and anything finer is visible. The reorder
// buffer holds the last ledger back at the page boundary.
var checkpointLedgers = []int{3, 2, 4, 1} // ledgers 100, 101, 102, 103

const checkpointPageLimit = 20

// ledgerEvents builds a contract event stream with counts[i] events in
// ledger first+i. Every ID is a real RPC cursor, so a checkpoint taken in the
// middle of a page can be resumed from.
func ledgerEvents(first uint32, counts ...int) []protocol.EventInfo {
	var out []protocol.EventInfo
	for i, n := range counts {
		ledger := first + uint32(i) //nolint:gosec // test data
		for tx := 1; tx <= n; tx++ {
			cur := protocol.Cursor{Ledger: ledger, Tx: uint32(tx), Op: 0, Event: 0} //nolint:gosec // test data
			out = append(out, protocol.EventInfo{
				EventType:       protocol.EventTypeContract,
				Ledger:          int32(ledger), //nolint:gosec // test data
				LedgerClosedAt:  time.Unix(int64(1700000000+ledger), 0).UTC().Format(time.RFC3339),
				ContractID:      "CBGSBAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAKKY3",
				ID:              cur.String(),
				TxIndex:         uint32(tx), //nolint:gosec // test data
				TransactionHash: fmt.Sprintf("%056x%08x", ledger, tx),
				TopicXDR:        []string{"AAAAAwAAAAc="},
				ValueXDR:        "AAAAAwAAAAc=",
			})
		}
	}
	return out
}

// checkpointSource serves checkpointLedgers from a fresh fake RPC.
func checkpointSource(t testing.TB) *stream.EventSource {
	t.Helper()
	srv := fakerpc.NewServer(ledgerEvents(100, checkpointLedgers...), fakerpc.WithPageLimit(checkpointPageLimit))
	src, err := stream.NewEventSource(srv, stream.EventQuery{StartLedger: 100, PageLimit: checkpointPageLimit})
	if err != nil {
		t.Fatalf("NewEventSource() error = %v", err)
	}
	return src
}

// checkpointIDs returns the record IDs of checkpointLedgers, by ledger.
func checkpointIDs() [][]string {
	var ids [][]string
	for _, e := range ledgerEvents(100, checkpointLedgers...) {
		i := int(e.Ledger) - 100
		for len(ids) <= i {
			ids = append(ids, nil)
		}
		ids[i] = append(ids[i], e.ID)
	}
	return ids
}

// deliveryCheckingState fails the test if a checkpoint commits a resume
// point beyond the last record the sink has received.
type deliveryCheckingState struct {
	t         *testing.T
	delivered *collector
	saves     int
}

func (s *deliveryCheckingState) Load() (stream.State, error) { return stream.State{}, nil }

func (s *deliveryCheckingState) Save(st stream.State) error {
	s.saves++
	last := ""
	if n := len(s.delivered.ids); n > 0 {
		last = s.delivered.ids[n-1]
	}
	// IDs and event cursors are fixed-width, so they compare as strings.
	if st.PagingToken > last {
		s.t.Errorf("checkpoint resumes from %s, past the last delivered record %q: a restart would skip what lies between",
			st.PagingToken, last)
	}
	return nil
}

// TestCheckpointNeverRunsAheadOfDelivery checks that a checkpoint never
// commits a resume point beyond the last record the sink has received.
//
// The fetch cursor does run ahead: at a page boundary it is past every
// record of the page, including the last ledger's, which the reorder buffer
// holds back until it knows the next page cannot add to it. A checkpoint
// that committed it would let a crash before the release skip those records
// for good on restart.
func TestCheckpointNeverRunsAheadOfDelivery(t *testing.T) {
	t.Parallel()

	sink := &collector{}
	state := &deliveryCheckingState{t: t, delivered: sink}
	tailer, err := stream.NewTailer(checkpointSource(t), sink, stream.Options{State: state, Clock: newFakeClock()})
	if err != nil {
		t.Fatalf("NewTailer() error = %v", err)
	}
	if err := tailer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if state.saves < 2 {
		t.Fatalf("took %d checkpoints, want the page boundary and the end of the run", state.saves)
	}
	if want := len(ledgerEvents(100, checkpointLedgers...)); len(sink.ids) != want {
		t.Errorf("delivered %d records, want %d", len(sink.ids), want)
	}
}
