package sink_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// TestTradeGoldenJSON keeps the trade shape documented in the README in step
// with the NDJSON sink. Update the golden files when the Trade struct or its
// JSON wrapper changes.
func TestTradeGoldenJSON(t *testing.T) {
	t.Parallel()

	closeTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name   string
		record stream.Record
		golden string
	}{
		{
			name: "path payment",
			record: stream.Record{
				ID:       "0000000042-000002-000000",
				Sequence: 42,
				Time:     closeTime,
				Kind:     stream.KindTrade,
				Trade: &stream.Trade{
					Protocol:  "classic",
					TxHash:    "abc",
					Trader:    "G...",
					Taker:     "G...",
					Operation: "path_payment_strict_send",
					AssetIn:   "XLM",
					AmountIn:  "2.0000000",
					AssetOut:  "XLM",
					AmountOut: "1.9500000",
					Price:     "0.97500000",
					OpIndex:   0,
				},
			},
			golden: "trade_path_payment.json",
		},
		{
			name: "soroban swap",
			record: stream.Record{
				ID:       "0000000043-000001-000000",
				Sequence: 43,
				Time:     closeTime,
				Kind:     stream.KindTrade,
				Trade: &stream.Trade{
					Protocol:   "soroban",
					TxHash:     "tx",
					Trader:     "G...",
					Taker:      "G...",
					Operation:  "swap",
					AssetIn:    "C...",
					AmountIn:   "100",
					AmountUnit: "raw token units",
					AssetOut:   "C...",
					AmountOut:  "250",
					Price:      "2.50000000",
					OpIndex:    0,
				},
			},
			golden: "trade_soroban.json",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sink.EncodeRecord(tc.record, false)
			if err != nil {
				t.Fatalf("EncodeRecord() error = %v", err)
			}
			want, err := os.ReadFile(filepath.Join("testdata", tc.golden))
			if err != nil {
				t.Fatalf("reading %s: %v", tc.golden, err)
			}
			if string(got) != string(want) {
				t.Fatalf("JSON does not match %s\n got: %s\nwant: %s", tc.golden, got, want)
			}
		})
	}
}
