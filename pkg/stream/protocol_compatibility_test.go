package stream_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func protocolContractEvent(t *testing.T, action string, data int64) xdr.ContractEvent {
	t.Helper()
	contractID := xdr.ContractId{}
	for i := range contractID {
		contractID[i] = byte(i + 1)
	}
	sym := xdr.ScSymbol(action)
	topic := xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &sym}
	value := xdr.Int64(data)
	return xdr.ContractEvent{
		Ext:        xdr.ExtensionPoint{V: 0},
		ContractId: &contractID,
		Type:       xdr.ContractEventTypeContract,
		Body: xdr.ContractEventBody{
			V: 0,
			V0: &xdr.ContractEventV0{
				Topics: []xdr.ScVal{topic},
				Data:   xdr.ScVal{Type: xdr.ScValTypeScvI64, I64: &value},
			},
		},
	}
}

func protocolLCMWithMeta(seq uint32, meta xdr.TransactionMeta) *xdr.LedgerCloseMeta {
	txHash := xdr.Hash{0xaa}
	return &xdr.LedgerCloseMeta{
		V: 0,
		V0: &xdr.LedgerCloseMetaV0{
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Hash: xdr.Hash{0x01},
				Header: xdr.LedgerHeader{
					LedgerSeq: xdr.Uint32(seq),
					ScpValue:  xdr.StellarValue{CloseTime: xdr.TimePoint(1_700_000_000)},
				},
			},
			TxProcessing: []xdr.TransactionResultMeta{{
				Result:            xdr.TransactionResultPair{TransactionHash: txHash},
				TxApplyProcessing: meta,
			}},
		},
	}
}

// TestProtocolCompatEventsFromMetaV3AndV4 covers both event-bearing
// TransactionMeta arms: V3 keeps events under SorobanMeta.Events, while V4
// stores staged TransactionEvent values under V4.Events. Every V4 stage is
// flattened into the same event stream and identified by the LCM-derived ID.
func TestProtocolCompatEventsFromMetaV3AndV4(t *testing.T) {
	t.Parallel()

	v3 := xdr.TransactionMeta{
		V: 3,
		V3: &xdr.TransactionMetaV3{
			SorobanMeta: &xdr.SorobanTransactionMeta{
				Events: []xdr.ContractEvent{protocolContractEvent(t, "v3", 1)},
			},
		},
	}
	fromV3 := stream.ExtractEventsFromLedgerCloseMeta(protocolLCMWithMeta(100, v3))
	if len(fromV3) != 1 {
		t.Fatalf("V3 events = %d, want 1", len(fromV3))
	}
	if fromV3[0].ID != "0000000100-000000-000000" {
		t.Errorf("V3 event ID = %q, want LCM-derived 0000000100-000000-000000", fromV3[0].ID)
	}
	if len(fromV3[0].Event.TxHash) != 64 || fromV3[0].Event.TxHash == "" {
		t.Errorf("V3 event tx hash = %q, want a 64-character hex hash", fromV3[0].Event.TxHash)
	}

	event := protocolContractEvent(t, "unified", 2)
	v4 := xdr.TransactionMeta{
		V: 4,
		V4: &xdr.TransactionMetaV4{
			Events: []xdr.TransactionEvent{
				{Stage: xdr.TransactionEventStageTransactionEventStageBeforeAllTxs, Event: event},
				{Stage: xdr.TransactionEventStageTransactionEventStageAfterTx, Event: event},
				{Stage: xdr.TransactionEventStageTransactionEventStageAfterAllTxs, Event: event},
			},
		},
	}
	fromV4 := stream.ExtractEventsFromLedgerCloseMeta(protocolLCMWithMeta(101, v4))
	if len(fromV4) != 3 {
		t.Fatalf("V4 events = %d, want 3 (all stages flattened)", len(fromV4))
	}
	for i, rec := range fromV4 {
		wantID := fmt.Sprintf("%010d-%06d-%06d", 101, 0, i)
		if rec.ID != wantID {
			t.Errorf("V4 event %d ID = %q, want %q", i, rec.ID, wantID)
		}
		if rec.Event.ContractID == "" || len(rec.Event.TopicXDR) != 1 || rec.Event.ValueXDR == "" {
			t.Errorf("V4 event %d is incomplete: %+v", i, rec.Event)
		}
	}

	standard := stream.ExtractEventsFromLedgerCloseMetaStandard(protocolLCMWithMeta(101, v4))
	if len(standard) != len(fromV4) {
		t.Errorf("standard extractor V4 events = %d, want %d", len(standard), len(fromV4))
	}
}

// TestProtocolCompatStorageUnknownMetaVersion covers what happens when a
// future TransactionMeta arm (V=5, unknown to go-stellar-sdk v0.7.3) arrives:
// decoding fails with the SDK union error, and --skip-unknown-meta skips that
// transaction instead of stopping the stream.
func TestProtocolCompatStorageUnknownMetaVersion(t *testing.T) {
	t.Parallel()

	// TransactionMeta is a union whose first XDR field is the int32 version.
	unknownMeta := base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 5})
	srv := fakerpc.NewTransactionServer([]protocol.TransactionInfo{
		testTransaction(700, 1, "unknown-meta", unknownMeta),
	})

	src, err := stream.NewStorageChangeSource(srv, stream.StorageChangeQuery{})
	if err != nil {
		t.Fatalf("NewStorageChangeSource() error = %v", err)
	}
	_, err = src.Fetch(context.Background(), "")
	if err == nil {
		t.Fatal("Fetch() succeeded for an unknown transaction meta version")
	}
	if !strings.Contains(err.Error(), "decoding result meta") ||
		!strings.Contains(err.Error(), "union TransactionMeta has invalid V") {
		t.Errorf("error = %v, want the SDK invalid-V decode error", err)
	}

	skipSrc, err := stream.NewStorageChangeSource(srv, stream.StorageChangeQuery{SkipUnknownMeta: true})
	if err != nil {
		t.Fatalf("NewStorageChangeSource(SkipUnknownMeta) error = %v", err)
	}
	records := fetchStorage(t, skipSrc)
	if len(records) != 0 {
		t.Errorf("SkipUnknownMeta emitted %d records, want 0", len(records))
	}
}

// TestProtocolCompatLedgerSummaryIDs pins the ledger-summary ID format shared
// by getLedgers, fee-stats, and history-archive replay.
func TestProtocolCompatLedgerSummaryIDs(t *testing.T) {
	t.Parallel()

	srv := fakerpc.NewLedgerServer([]protocol.LedgerInfo{{
		Sequence:       42,
		Hash:           strings.Repeat("ab", 32),
		LedgerHeader:   "",
		LedgerMetadata: "",
	}})
	src := stream.NewLedgerSource(srv, stream.LedgerQuery{StartLedger: 42})
	batch, err := src.Fetch(context.Background(), "")
	if err != nil {
		t.Fatalf("Fetch() error = %v", err)
	}
	if len(batch.Records) != 1 {
		t.Fatalf("records = %d, want 1", len(batch.Records))
	}
	if got, want := batch.Records[0].ID, fmt.Sprintf("%010d", 42); got != want {
		t.Errorf("ledger ID = %q, want %q", got, want)
	}
}
