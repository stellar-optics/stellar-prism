package stream

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/support/compressxdr"
	"github.com/stellar/go-stellar-sdk/support/datastore"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
)

// writeDatastoreFixture builds an on-disk SEP-54 store holding ledgers
// 100-199 in two batch files of 50, each ledger carrying one contract
// event in operation 0. It returns the store directory.
func writeDatastoreFixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	schema := datastore.DataStoreSchema{LedgersPerFile: 50, FilesPerPartition: 1}
	manifest := `{"networkPassphrase":"Test SDF Network ; September 2015","version":"1.0","compression":"zstd","ledgersPerBatch":50,"batchesPerPartition":1}`
	if err := os.WriteFile(filepath.Join(dir, ".config.json"), []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, start := range []uint32{100, 150} {
		batch := xdr.LedgerCloseMetaBatch{StartSequence: xdr.Uint32(start), EndSequence: xdr.Uint32(start + 49)}
		for seq := start; seq < start+50; seq++ {
			batch.LedgerCloseMetas = append(batch.LedgerCloseMetas, datastoreTestMeta(seq))
		}
		key := schema.GetObjectKeyFromSequenceNumber(start)
		path := filepath.Join(dir, key)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := compressxdr.NewXDREncoder(&compressxdr.ZstdCompressor{}, &batch).WriteTo(f); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func datastoreTestMeta(seq uint32) xdr.LedgerCloseMeta {
	result, err := xdr.NewTransactionResultResult(xdr.TransactionResultCodeTxSuccess, []xdr.OperationResult{})
	if err != nil {
		panic(err)
	}
	return xdr.LedgerCloseMeta{
		V: 0,
		V0: &xdr.LedgerCloseMetaV0{
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Hash: xdr.Hash{byte(seq)},
				Header: xdr.LedgerHeader{
					LedgerSeq: xdr.Uint32(seq),
					ScpValue:  xdr.StellarValue{CloseTime: xdr.TimePoint(1700000000 + int64(seq)*5)},
				},
			},
			TxProcessing: []xdr.TransactionResultMeta{
				{
					Result: xdr.TransactionResultPair{TransactionHash: xdr.Hash{byte(seq), 0xaa}, Result: xdr.TransactionResult{Result: result}},
					TxApplyProcessing: xdr.TransactionMeta{
						V: 4,
						V4: &xdr.TransactionMetaV4{
							Operations: []xdr.OperationMetaV2{
								{Events: []xdr.ContractEvent{v4ContractEvent("transfer")}},
							},
						},
					},
				},
			},
		},
	}
}

func TestDatastoreSourceReadsBatchesOffline(t *testing.T) {
	t.Parallel()
	dir := writeDatastoreFixture(t)

	tests := []struct {
		name string
		kind DatastoreKind
	}{
		{name: "events", kind: DatastoreEvents},
		{name: "ledgers", kind: DatastoreLedgers},
		{name: "transactions", kind: DatastoreTransactions},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			src, err := NewDatastoreSource(context.Background(), DatastoreConfig{
				URL: "file://" + dir, Kind: tc.kind, StartLedger: 100,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = src.Close() }()

			var ids []string
			cursor := ""
			for {
				batch, err := src.Fetch(context.Background(), cursor)
				if err != nil {
					t.Fatal(err)
				}
				if len(batch.Records) == 0 {
					break
				}
				for _, record := range batch.Records {
					ids = append(ids, record.ID)
				}
				cursor = batch.NextCursor
			}
			if len(ids) != 100 {
				t.Fatalf("records = %d, want 100 (two batch files)", len(ids))
			}
			for i := 1; i < len(ids); i++ {
				if ids[i] <= ids[i-1] {
					t.Fatalf("IDs not strictly increasing at %d: %q then %q", i, ids[i-1], ids[i])
				}
			}
			if tc.kind == DatastoreEvents {
				want := protocol.Cursor{Ledger: 100, Tx: 0, Op: 0, Event: 0}.String()
				if ids[0] != want {
					t.Fatalf("first event ID = %q, want RPC-identical %q", ids[0], want)
				}
			}
		})
	}
}

func TestDatastoreSourceRejectsBadURL(t *testing.T) {
	t.Parallel()
	if _, err := NewDatastoreSource(context.Background(), DatastoreConfig{URL: "ftp://example.com/store"}); err == nil {
		t.Fatal("unsupported scheme accepted")
	}
}

// TestHandoverDatastoreToRPCExactlyOnce is the acceptance scenario:
// the datastore covers ledgers 100-199, fakerpc covers 150-300, and the
// combined stream must contain every event exactly once.
func TestHandoverDatastoreToRPCExactlyOnce(t *testing.T) {
	t.Parallel()
	dir := writeDatastoreFixture(t)

	archive, err := NewDatastoreSource(context.Background(), DatastoreConfig{
		URL: "file://" + dir, Kind: DatastoreEvents, StartLedger: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = archive.Close() }()

	// fakerpc events use Tx 1 in their cursor IDs; rebuild them with the
	// same Tx/Op/Event coordinates the datastore extraction produces so
	// the IDs are directly comparable across the handover.
	var rpcEvents []protocol.EventInfo
	for ledger := uint32(150); ledger <= 300; ledger++ {
		rpcEvents = append(rpcEvents, protocol.EventInfo{
			ID:         protocol.Cursor{Ledger: ledger, Tx: 0, Op: 0, Event: 0}.String(),
			Ledger:     int32(ledger), //nolint:gosec // test data
			EventType:  protocol.EventTypeContract,
			ContractID: "CBGSBAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAKKY3",
			TopicXDR:   []string{"AAAAAwAAAAc="},
			ValueXDR:   "AAAAAwAAAAc=",
		})
	}
	srv := fakerpc.NewServer(rpcEvents, fakerpc.WithPageLimit(25))

	handover := NewHandoverSource(archive, 100,
		func(context.Context) (uint32, error) { return 150, nil },
		func(start uint32) (Source, error) {
			return NewEventSource(srv, EventQuery{StartLedger: start, PageLimit: 25})
		})

	sink := &idCollector{}
	tailer, tErr := NewTailer(handover, sink, Options{})
	if tErr != nil {
		t.Fatal(tErr)
	}
	if err := tailer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(sink.ids) != 201 {
		t.Fatalf("emitted %d records, want 201 (ledgers 100-300)", len(sink.ids))
	}
	for i, id := range sink.ids {
		want := protocol.Cursor{Ledger: uint32(100 + i), Tx: 0, Op: 0, Event: 0}.String() //nolint:gosec // test data
		if id != want {
			t.Fatalf("record %d = %q, want %q", i, id, want)
		}
	}
	if duplicates := tailer.Stats().Duplicates; duplicates != 0 {
		t.Fatalf("Stats().Duplicates = %d, want 0", duplicates)
	}
}
