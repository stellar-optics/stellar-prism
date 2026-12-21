package stream

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"
)

func corpusResultMetaSeed(tb testing.TB, name string) []byte {
	tb.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "rpc", name))
	if err != nil {
		tb.Fatalf("reading corpus fixture %s: %v", name, err)
	}
	var resp struct {
		Transactions []struct {
			ResultMetaXDR string `json:"resultMetaXdr"`
		} `json:"transactions"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		tb.Fatalf("decoding corpus fixture %s: %v", name, err)
	}
	if len(resp.Transactions) == 0 {
		tb.Fatalf("corpus fixture %s has no transactions", name)
	}
	meta, err := base64.StdEncoding.DecodeString(resp.Transactions[0].ResultMetaXDR)
	if err != nil {
		tb.Fatalf("decoding resultMetaXdr in %s: %v", name, err)
	}
	return meta
}

func sampleEventLedgerCloseMeta(tb testing.TB) xdr.LedgerCloseMeta {
	tb.Helper()
	symbol, err := xdr.NewScVal(xdr.ScValTypeScvSymbol, xdr.ScSymbol("transfer"))
	if err != nil {
		tb.Fatal(err)
	}
	data, err := xdr.NewScVal(xdr.ScValTypeScvU32, xdr.Uint32(7))
	if err != nil {
		tb.Fatal(err)
	}
	var contractID xdr.ContractId
	contractID[0] = 1
	event := xdr.ContractEvent{
		ContractId: &contractID,
		Type:       xdr.ContractEventTypeContract,
		Body: xdr.ContractEventBody{
			V: 0,
			V0: &xdr.ContractEventV0{
				Topics: []xdr.ScVal{symbol},
				Data:   data,
			},
		},
	}
	meta := xdr.TransactionMeta{
		V: 4,
		V4: &xdr.TransactionMetaV4{
			Operations: []xdr.OperationMetaV2{{Events: []xdr.ContractEvent{event}}},
		},
	}
	return xdr.LedgerCloseMeta{
		V: 0,
		V0: &xdr.LedgerCloseMetaV0{
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Header: xdr.LedgerHeader{
					LedgerSeq: 1,
					ScpValue:  xdr.StellarValue{CloseTime: xdr.TimePoint(1700000000)},
				},
			},
			TxProcessing: []xdr.TransactionResultMeta{{
				Result: xdr.TransactionResultPair{
					TransactionHash: xdr.Hash{1},
					Result: xdr.TransactionResult{
						Result: xdr.TransactionResultResult{
							Code:    xdr.TransactionResultCodeTxSuccess,
							Results: &[]xdr.OperationResult{},
						},
					},
				},
				TxApplyProcessing: meta,
			}},
		},
	}
}

// FuzzTransactionMetaStorage feeds arbitrary bytes to TransactionMeta decoding
// and the storage-change extractor, including real Protocol 22/23 result meta.
func FuzzTransactionMetaStorage(f *testing.F) {
	for _, name := range []string{
		"p22_path_payment.transactions.json",
		"p22_failed_contract_call.transactions.json",
		"p23_auto_restore.transactions.json",
		"p23_swap.transactions.json",
	} {
		f.Add(corpusResultMetaSeed(f, name))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 128*1024 {
			t.Skip()
		}
		var meta xdr.TransactionMeta
		if err := meta.UnmarshalBinary(data); err != nil {
			return
		}
		groups, err := metaChanges(&meta)
		if err != nil {
			return
		}
		for _, group := range groups {
			for i := range group {
				_, _, _ = storageChangePayload(&group[i])
			}
		}
	})
}

// FuzzLedgerCloseMetaEvents exercises LedgerCloseMeta decoding, all event
// extraction paths and the storage-change extractor.
func FuzzLedgerCloseMetaEvents(f *testing.F) {
	seed := sampleEventLedgerCloseMeta(f)
	var buf []byte
	w := &sliceWriter{buf: buf}
	if _, err := xdr.Marshal(w, seed); err != nil {
		f.Fatalf("marshalling seed LedgerCloseMeta: %v", err)
	}
	f.Add(w.buf)

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 128*1024 {
			t.Skip()
		}
		var lcm xdr.LedgerCloseMeta
		if err := lcm.UnmarshalBinary(data); err != nil {
			return
		}
		_ = ExtractEventsFromLedgerCloseMeta(&lcm)
		pooled := ExtractEventsFromLedgerCloseMetaPooled(&lcm)
		ReleaseEvents(pooled)
		_ = ExtractEventsFromLedgerCloseMetaStandard(&lcm)
		for i := 0; i < lcm.CountTransactions(); i++ {
			meta := lcm.TxApplyProcessing(i)
			groups, err := metaChanges(&meta)
			if err != nil {
				continue
			}
			for _, group := range groups {
				for j := range group {
					_, _, _ = storageChangePayload(&group[j])
				}
			}
		}
	})
}

type sliceWriter struct{ buf []byte }

func (w *sliceWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	return len(p), nil
}
