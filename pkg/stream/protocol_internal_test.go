package stream

import (
	"encoding/base64"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"
)

// TestProtocolCompatSorobanEventsFromMetaV3AndV4 pins where Soroban events
// live in each TransactionMeta arm and that V4 stages are flattened.
func TestProtocolCompatSorobanEventsFromMetaV3AndV4(t *testing.T) {
	t.Parallel()

	value := xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: new(xdr.Uint32)}
	event := xdr.ContractEvent{
		Type: xdr.ContractEventTypeContract,
		Body: xdr.ContractEventBody{V: 0, V0: &xdr.ContractEventV0{Data: value}},
	}
	v3 := xdr.TransactionMeta{
		V: 3,
		V3: &xdr.TransactionMetaV3{
			SorobanMeta: &xdr.SorobanTransactionMeta{Events: []xdr.ContractEvent{event}},
		},
	}
	if got := collectMetaEvents(v3); len(got) != 1 {
		t.Errorf("V3 soroban events = %d, want 1", len(got))
	}
	v4 := xdr.TransactionMeta{
		V: 4,
		V4: &xdr.TransactionMetaV4{
			Events: []xdr.TransactionEvent{
				{Stage: xdr.TransactionEventStageTransactionEventStageBeforeAllTxs, Event: event},
				{Stage: xdr.TransactionEventStageTransactionEventStageAfterAllTxs, Event: event},
			},
		},
	}
	if got := collectMetaEvents(v4); len(got) != 2 {
		t.Errorf("V4 soroban events = %d, want 2", len(got))
	}
}

// TestProtocolCompatFeeStatsResourceFeeMetaVersions covers Soroban resource
// fee extraction from both V3 and V4 meta and the zero result for an unknown
// or malformed meta payload.
func TestProtocolCompatFeeStatsResourceFeeMetaVersions(t *testing.T) {
	t.Parallel()

	ext := xdr.SorobanTransactionMetaExt{
		V: 1,
		V1: &xdr.SorobanTransactionMetaExtV1{
			TotalNonRefundableResourceFeeCharged: 100,
			TotalRefundableResourceFeeCharged:    200,
		},
	}
	returnValue := xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: new(xdr.Uint32)}
	v3 := xdr.TransactionMeta{
		V: 3,
		V3: &xdr.TransactionMetaV3{
			SorobanMeta: &xdr.SorobanTransactionMeta{Ext: ext, ReturnValue: returnValue},
		},
	}
	if got := sorobanResourceFee(encodeMetaForProtocolTest(t, v3)); got != 300 {
		t.Errorf("V3 resource fee = %d, want 300", got)
	}
	v4 := xdr.TransactionMeta{
		V: 4,
		V4: &xdr.TransactionMetaV4{
			SorobanMeta: &xdr.SorobanTransactionMetaV2{Ext: ext},
		},
	}
	if got := sorobanResourceFee(encodeMetaForProtocolTest(t, v4)); got != 300 {
		t.Errorf("V4 resource fee = %d, want 300", got)
	}
	if got := sorobanResourceFee("not-xdr"); got != 0 {
		t.Errorf("malformed meta resource fee = %d, want 0", got)
	}
}

func sorobanResourceFee(b64Meta string) int64 {
	raw, err := base64.StdEncoding.DecodeString(b64Meta)
	if err != nil {
		return 0
	}
	var meta xdr.TransactionMeta
	if err := meta.UnmarshalBinary(raw); err != nil {
		return 0
	}
	return sorobanResourceFeeFromMeta(meta)
}

func encodeMetaForProtocolTest(t *testing.T, meta xdr.TransactionMeta) string {
	t.Helper()
	raw, err := meta.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary() error = %v", err)
	}
	return base64.StdEncoding.EncodeToString(raw)
}
