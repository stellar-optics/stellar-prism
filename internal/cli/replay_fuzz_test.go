package cli

import (
	"bytes"
	"compress/gzip"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"
)

func fuzzLedgerCloseMeta(seq uint32) xdr.LedgerCloseMeta {
	return xdr.LedgerCloseMeta{
		V: 0,
		V0: &xdr.LedgerCloseMetaV0{
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Hash: xdr.Hash{byte(seq >> 24), byte(seq >> 16), byte(seq >> 8), byte(seq)},
				Header: xdr.LedgerHeader{
					LedgerSeq: xdr.Uint32(seq),
					ScpValue:  xdr.StellarValue{CloseTime: xdr.TimePoint(1700000000 + int64(seq)*5)},
				},
			},
		},
	}
}

// FuzzParseLedgerCloseMetaStream feeds arbitrary decompressed archive data to
// gzip decoding, framed/unframed XDR parsing and record conversion.
func FuzzParseLedgerCloseMetaStream(f *testing.F) {
	meta := fuzzLedgerCloseMeta(60)

	var unframed bytes.Buffer
	if _, err := xdr.Marshal(&unframed, meta); err != nil {
		f.Fatalf("marshalling unframed seed: %v", err)
	}
	f.Add(unframed.Bytes())

	var framed bytes.Buffer
	if err := xdr.MarshalFramed(&framed, meta); err != nil {
		f.Fatalf("marshalling framed seed: %v", err)
	}
	f.Add(framed.Bytes())
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 0})
	f.Add(bytes.Repeat([]byte{0xff}, 64))

	f.Fuzz(func(t *testing.T, payload []byte) {
		if len(payload) > 64*1024 {
			t.Skip()
		}
		var compressed bytes.Buffer
		zw := gzip.NewWriter(&compressed)
		if _, err := zw.Write(payload); err != nil {
			t.Fatal(err)
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		metas, err := parseLedgerCloseMetaStream(bytes.NewReader(compressed.Bytes()))
		if err != nil {
			return
		}
		for _, meta := range metas {
			_, _ = ledgerCloseMetaToRecord(meta)
		}
	})
}
