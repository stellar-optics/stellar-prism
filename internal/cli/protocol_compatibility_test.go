package cli

import (
	"strings"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"
)

// TestProtocolCompatReplayLCMV2 checks the replay path accepts the Protocol 23
// LedgerCloseMeta V2 arm and produces the shared ledger-summary ID.
func TestProtocolCompatReplayLCMV2(t *testing.T) {
	t.Parallel()

	meta := xdr.LedgerCloseMeta{
		V: 2,
		V2: &xdr.LedgerCloseMetaV2{
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Hash: xdr.Hash{0x02},
				Header: xdr.LedgerHeader{
					LedgerSeq: xdr.Uint32(42),
					ScpValue:  xdr.StellarValue{CloseTime: xdr.TimePoint(1_700_000_000)},
				},
			},
			TxSet: xdr.GeneralizedTransactionSet{
				V:       1,
				V1TxSet: &xdr.TransactionSetV1{},
			},
		},
	}
	record, err := ledgerCloseMetaToRecord(meta)
	if err != nil {
		t.Fatalf("ledgerCloseMetaToRecord(V2) error = %v", err)
	}
	if got, want := record.ID, "0000000042"; got != want {
		t.Errorf("V2 ledger record ID = %q, want %q", got, want)
	}
	if record.Sequence != 42 || record.Close == nil || record.Close.MetadataXDR == "" {
		t.Errorf("V2 ledger record = %+v, want sequence 42 with metadata", record)
	}
}

// TestProtocolCompatReplayUnknownLCM checks an unknown future LedgerCloseMeta
// arm fails replay parsing with the SDK invalid-V error rather than being
// silently skipped.
func TestProtocolCompatReplayUnknownLCM(t *testing.T) {
	t.Parallel()

	// LedgerCloseMeta is a union whose first XDR field is the int32 version.
	raw := []byte{0, 0, 0, 3}
	_, err := parseUnframedLedgerCloseMeta(raw)
	if err == nil {
		t.Fatal("parseUnframedLedgerCloseMeta() succeeded for an unknown LCM version")
	}
	if !strings.Contains(err.Error(), "union LedgerCloseMeta has invalid V") {
		t.Errorf("error = %v, want the SDK invalid-V decode error", err)
	}
}
