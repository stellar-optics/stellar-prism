package stream

import (
	"context"
	"reflect"
	"strings"
	"testing"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
)

func TestAverageFeesUsesMostRecentLedgers(t *testing.T) {
	samples := map[uint32][]int64{10: {100, 200}, 11: {300}, 12: {900}}
	if got := averageFees(samples, 2); got != 600 {
		t.Fatalf("two-ledger average = %v, want 600", got)
	}
	if got := averageFees(samples, 10); got != 375 {
		t.Fatalf("all-ledger average = %v, want 375", got)
	}
}

func TestNearestRank(t *testing.T) {
	t.Parallel()
	ten := []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	twenty := make([]int64, 20)
	for i := range twenty {
		twenty[i] = int64(i + 1)
	}
	tests := []struct {
		name   string
		sorted []int64
		p      int
		want   int64
	}{
		{name: "single value at every percentile", sorted: []int64{100}, p: 99, want: 100},
		{name: "p10 of ten", sorted: ten, p: 10, want: 1},
		{name: "p50 of ten", sorted: ten, p: 50, want: 5},
		{name: "p90 of ten", sorted: ten, p: 90, want: 9},
		{name: "p95 of ten rounds up to the last", sorted: ten, p: 95, want: 10},
		{name: "p95 of twenty is the nineteenth", sorted: twenty, p: 95, want: 19},
		{name: "p99 of ten rounds up to the last", sorted: ten, p: 99, want: 10},
		{name: "p50 of an odd count is the middle", sorted: []int64{1, 2, 3}, p: 50, want: 2},
		{name: "p0 clamps to the first rank", sorted: ten, p: 0, want: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := nearestRank(tc.sorted, tc.p); got != tc.want {
				t.Fatalf("nearestRank(p%d) = %d, want %d", tc.p, got, tc.want)
			}
		})
	}
}

func TestFeeDistribution(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		values []int64
		want   *FeeDistribution
	}{
		{name: "no values", values: nil, want: nil},
		{
			name:   "unsorted input with a clear mode",
			values: []int64{500, 100, 100, 100, 200, 1000},
			want:   &FeeDistribution{Min: 100, Mode: 100, P10: 100, P50: 100, P90: 1000, P95: 1000, P99: 1000, Max: 1000},
		},
		{
			name:   "tied mode resolves to the smallest value",
			values: []int64{300, 200, 300, 200},
			want:   &FeeDistribution{Min: 200, Mode: 200, P10: 200, P50: 200, P90: 300, P95: 300, P99: 300, Max: 300},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			in := append([]int64(nil), tc.values...)
			got := feeDistribution(in)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("feeDistribution = %+v, want %+v", got, tc.want)
			}
			if !reflect.DeepEqual(in, tc.values) && tc.values != nil {
				t.Fatalf("feeDistribution modified its input: %v", in)
			}
		})
	}
}

func TestSurgePricing(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		baseFee    uint32
		capacity   float64
		charged    *FeeDistribution
		wantSurge  bool
		wantReason string
	}{
		{name: "empty ledger", baseFee: 100},
		{name: "everyone paid the base fee", baseFee: 100, capacity: 0.4, charged: &FeeDistribution{Min: 100}},
		{name: "cheapest paid above base", baseFee: 100, capacity: 0.4, charged: &FeeDistribution{Min: 150}, wantSurge: true, wantReason: SurgeReasonFee},
		{name: "classic lane full", baseFee: 100, capacity: 1, charged: &FeeDistribution{Min: 100}, wantSurge: true, wantReason: SurgeReasonCapacity},
		{name: "both triggers", baseFee: 100, capacity: 1, charged: &FeeDistribution{Min: 200}, wantSurge: true, wantReason: SurgeReasonCapacity + "+" + SurgeReasonFee},
		{name: "unknown base fee never triggers on fee", baseFee: 0, capacity: 0.1, charged: &FeeDistribution{Min: 200}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			surge, reason := surgePricing(tc.baseFee, tc.capacity, tc.charged)
			if surge != tc.wantSurge || reason != tc.wantReason {
				t.Fatalf("surgePricing = (%v, %q), want (%v, %q)", surge, reason, tc.wantSurge, tc.wantReason)
			}
		})
	}
}

func TestSummarizeFeeMarket(t *testing.T) {
	t.Parallel()
	samples := []feeSample{
		// Classic, two operations, bid 1000 total, charged base fee.
		{ops: 2, bid: 1000, charged: 200},
		// Classic fee bump: one inner operation plus the wrapper.
		{ops: 2, bid: 600, charged: 400},
		// Soroban: resource fees are removed before the per-op division.
		{ops: 1, bid: 50_100, charged: 30_100, soroban: true, resourceBid: 50_000, resourceCharged: 30_000},
		// Unreadable envelope: skipped entirely.
		{ops: 0, bid: 0, charged: 100},
		// Result missing: contributes a bid but no charged sample.
		{ops: 1, bid: 300, charged: -1},
	}
	stats := &FeeStats{BaseFee: 100}
	summarizeFeeMarket(stats, 10, samples)

	if stats.Operations != 6 || stats.ClassicOperations != 5 {
		t.Fatalf("operations = %d (classic %d), want 6 (classic 5)", stats.Operations, stats.ClassicOperations)
	}
	if stats.MaxTxSetSize != 10 || stats.CapacityUsage != 0.5 {
		t.Fatalf("capacity = %d / %v, want 10 / 0.5", stats.MaxTxSetSize, stats.CapacityUsage)
	}
	// Charged per op: 100, 200, 100.
	wantCharged := &FeeDistribution{Min: 100, Mode: 100, P10: 100, P50: 100, P90: 200, P95: 200, P99: 200, Max: 200}
	if !reflect.DeepEqual(stats.InclusionFeeCharged, wantCharged) {
		t.Fatalf("charged = %+v, want %+v", stats.InclusionFeeCharged, wantCharged)
	}
	// Bid per op: 500, 300, 100, 300.
	wantBid := &FeeDistribution{Min: 100, Mode: 300, P10: 100, P50: 300, P90: 500, P95: 500, P99: 500, Max: 500}
	if !reflect.DeepEqual(stats.InclusionFeeBid, wantBid) {
		t.Fatalf("bid = %+v, want %+v", stats.InclusionFeeBid, wantBid)
	}
	if stats.SurgePricing {
		t.Fatalf("surge = %v (%q), want false: the cheapest paid the base fee and the lane was half full", stats.SurgePricing, stats.SurgeReason)
	}
}

func TestSummarizeFeeMarketEmptyLedger(t *testing.T) {
	t.Parallel()
	stats := &FeeStats{BaseFee: 100}
	summarizeFeeMarket(stats, 1000, nil)
	if stats.InclusionFeeCharged != nil || stats.InclusionFeeBid != nil || stats.SurgePricing || stats.CapacityUsage != 0 {
		t.Fatalf("empty ledger = %+v, want no distributions, no surge, zero usage", stats)
	}
}

func TestEnvelopeFeeTerms(t *testing.T) {
	t.Parallel()
	ops := func(n int) []xdr.Operation { return make([]xdr.Operation, n) }
	tests := []struct {
		name    string
		env     xdr.TransactionEnvelope
		wantOps int64
		wantBid int64
	}{
		{
			name:    "v1 transaction",
			env:     xdr.TransactionEnvelope{Type: xdr.EnvelopeTypeEnvelopeTypeTx, V1: &xdr.TransactionV1Envelope{Tx: xdr.Transaction{Fee: 300, Operations: ops(3)}}},
			wantOps: 3, wantBid: 300,
		},
		{
			name:    "v0 transaction",
			env:     xdr.TransactionEnvelope{Type: xdr.EnvelopeTypeEnvelopeTypeTxV0, V0: &xdr.TransactionV0Envelope{Tx: xdr.TransactionV0{Fee: 100, Operations: ops(1)}}},
			wantOps: 1, wantBid: 100,
		},
		{
			name: "fee bump counts the wrapper as an operation",
			env: xdr.TransactionEnvelope{Type: xdr.EnvelopeTypeEnvelopeTypeTxFeeBump, FeeBump: &xdr.FeeBumpTransactionEnvelope{Tx: xdr.FeeBumpTransaction{
				Fee:     900,
				InnerTx: xdr.FeeBumpTransactionInnerTx{Type: xdr.EnvelopeTypeEnvelopeTypeTx, V1: &xdr.TransactionV1Envelope{Tx: xdr.Transaction{Operations: ops(2)}}},
			}}},
			wantOps: 3, wantBid: 900,
		},
		{name: "missing body", env: xdr.TransactionEnvelope{Type: xdr.EnvelopeTypeEnvelopeTypeTx}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gotOps, gotBid := envelopeFeeTerms(tc.env)
			if gotOps != tc.wantOps || gotBid != tc.wantBid {
				t.Fatalf("envelopeFeeTerms = (%d, %d), want (%d, %d)", gotOps, gotBid, tc.wantOps, tc.wantBid)
			}
		})
	}
}

func makeFeeStatsLedger(t *testing.T, seq, baseFee, maxTxSetSize uint32) protocol.LedgerInfo {
	t.Helper()
	header := xdr.LedgerHeaderHistoryEntry{Header: xdr.LedgerHeader{
		LedgerSeq:          xdr.Uint32(seq),
		BaseFee:            xdr.Uint32(baseFee),
		BaseReserve:        5_000_000,
		MaxTxSetSize:       xdr.Uint32(maxTxSetSize),
		TotalCoins:         1_000_000_000,
		FeePool:            42,
		LedgerVersion:      23,
		ScpValue:           xdr.StellarValue{CloseTime: xdr.TimePoint(1_700_000_000 + int64(seq))},
		SkipList:           [4]xdr.Hash{},
		PreviousLedgerHash: xdr.Hash{},
	}}
	encoded, err := xdr.MarshalBase64(header)
	if err != nil {
		t.Fatalf("encoding ledger header: %v", err)
	}
	return protocol.LedgerInfo{
		Hash:            strings.Repeat("ab", 32),
		Sequence:        seq,
		LedgerCloseTime: 1_700_000_000 + int64(seq),
		LedgerHeader:    encoded,
	}
}

func makeFeeStatsTx(t *testing.T, seq uint32, appOrder int32, bid uint32, charged int64) protocol.TransactionInfo {
	t.Helper()
	env := xdr.TransactionEnvelope{
		Type: xdr.EnvelopeTypeEnvelopeTypeTx,
		V1: &xdr.TransactionV1Envelope{Tx: xdr.Transaction{
			SourceAccount: xdr.MuxedAccount{Type: xdr.CryptoKeyTypeKeyTypeEd25519, Ed25519: &xdr.Uint256{}},
			Fee:           xdr.Uint32(bid),
			SeqNum:        xdr.SequenceNumber(appOrder),
			Cond:          xdr.Preconditions{Type: xdr.PreconditionTypePrecondNone},
			Memo:          xdr.Memo{Type: xdr.MemoTypeMemoNone},
			Operations:    []xdr.Operation{{Body: xdr.OperationBody{Type: xdr.OperationTypeInflation}}},
		}},
	}
	envXDR, err := xdr.MarshalBase64(env)
	if err != nil {
		t.Fatalf("encoding envelope: %v", err)
	}
	results := []xdr.OperationResult{}
	result := xdr.TransactionResult{
		FeeCharged: xdr.Int64(charged),
		Result:     xdr.TransactionResultResult{Code: xdr.TransactionResultCodeTxSuccess, Results: &results},
	}
	resXDR, err := xdr.MarshalBase64(result)
	if err != nil {
		t.Fatalf("encoding result: %v", err)
	}
	return protocol.TransactionInfo{
		TransactionDetails: protocol.TransactionDetails{
			Status:           protocol.TransactionStatusSuccess,
			EnvelopeXDR:      envXDR,
			ResultXDR:        resXDR,
			Ledger:           seq,
			ApplicationOrder: appOrder,
		},
	}
}

func TestFeeStatsSourcePaginates450TransactionsWithMaxLimit(t *testing.T) {
	t.Parallel()
	const totalTxs = 450
	txs := make([]protocol.TransactionInfo, 0, totalTxs)
	for i := 1; i <= totalTxs; i++ {
		// Make the last 50 transactions have higher fees so truncation would skew P90/P95/Max.
		charged := int64(100)
		if i > 400 {
			charged = 500
		}
		txs = append(txs, makeFeeStatsTx(t, 1000, int32(i), uint32(charged*2), charged))
	}

	srv := fakerpc.NewLedgerServer(
		[]protocol.LedgerInfo{makeFeeStatsLedger(t, 1000, 100, 1000)},
		fakerpc.WithTransactions(txs),
		fakerpc.WithMaxTransactionsLimit(fakerpc.DefaultMaxTransactionsLimit),
	)

	// Even when caller asks for PageLimit above 200, FeeStatsSource clamps to 200.
	src, err := NewFeeStatsSource(srv, LedgerQuery{StartLedger: 1000, PageLimit: 1000})
	if err != nil {
		t.Fatalf("NewFeeStatsSource() error = %v", err)
	}
	batch, err := src.Fetch(context.Background(), "")
	if err != nil {
		t.Fatalf("Fetch() error = %v", err)
	}
	if len(batch.Records) != 1 {
		t.Fatalf("got %d records, want 1", len(batch.Records))
	}
	stats := batch.Records[0].FeeStats
	if stats == nil {
		t.Fatal("FeeStats is nil")
	}
	if stats.Transactions != totalTxs {
		t.Fatalf("Transactions = %d, want %d", stats.Transactions, totalTxs)
	}
	if stats.Truncated {
		t.Fatal("Truncated = true, want false")
	}
	if stats.InclusionFeeCharged == nil || stats.InclusionFeeCharged.Max != 500 || stats.InclusionFeeCharged.P95 != 500 {
		t.Fatalf("InclusionFeeCharged = %+v, want Max=500 and P95=500 from tail transactions", stats.InclusionFeeCharged)
	}
}

func TestFeeStatsSourcePageBoundaryAtEndOfLedger(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		ledgers       []uint32
		countsBySeq   map[uint32]int
		pageLimit     uint
		wantCounts    []uint32
		wantTruncated []bool
	}{
		{
			name:          "exact page boundary followed by next ledger",
			ledgers:       []uint32{1000, 1001},
			countsBySeq:   map[uint32]int{1000: 200, 1001: 25},
			pageLimit:     200,
			wantCounts:    []uint32{200, 25},
			wantTruncated: []bool{false, false},
		},
		{
			name:          "exact page boundary at final ledger",
			ledgers:       []uint32{1000},
			countsBySeq:   map[uint32]int{1000: 200},
			pageLimit:     200,
			wantCounts:    []uint32{200},
			wantTruncated: []bool{false},
		},
		{
			name:          "smaller custom page size with exact multiple",
			ledgers:       []uint32{1000, 1001},
			countsBySeq:   map[uint32]int{1000: 100, 1001: 50},
			pageLimit:     50,
			wantCounts:    []uint32{100, 50},
			wantTruncated: []bool{false, false},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var ledgers []protocol.LedgerInfo
			var txs []protocol.TransactionInfo
			for _, seq := range tc.ledgers {
				ledgers = append(ledgers, makeFeeStatsLedger(t, seq, 100, 1000))
				for i := 1; i <= tc.countsBySeq[seq]; i++ {
					txs = append(txs, makeFeeStatsTx(t, seq, int32(i), 200, 100))
				}
			}
			srv := fakerpc.NewLedgerServer(
				ledgers,
				fakerpc.WithTransactions(txs),
				fakerpc.WithMaxTransactionsLimit(fakerpc.DefaultMaxTransactionsLimit),
			)
			src, err := NewFeeStatsSource(srv, LedgerQuery{StartLedger: tc.ledgers[0], PageLimit: tc.pageLimit})
			if err != nil {
				t.Fatalf("NewFeeStatsSource() error = %v", err)
			}
			batch, err := src.Fetch(context.Background(), "")
			if err != nil {
				t.Fatalf("Fetch() error = %v", err)
			}
			if len(batch.Records) != len(tc.wantCounts) {
				t.Fatalf("got %d records, want %d", len(batch.Records), len(tc.wantCounts))
			}
			for i, rec := range batch.Records {
				if rec.FeeStats.Transactions != tc.wantCounts[i] {
					t.Errorf("record[%d] Transactions = %d, want %d", i, rec.FeeStats.Transactions, tc.wantCounts[i])
				}
				if rec.FeeStats.Truncated != tc.wantTruncated[i] {
					t.Errorf("record[%d] Truncated = %v, want %v", i, rec.FeeStats.Truncated, tc.wantTruncated[i])
				}
			}
		})
	}
}

func TestFeeStatsSourceMarksTruncatedWhenPaginationStopsEarly(t *testing.T) {
	t.Parallel()
	txs := make([]protocol.TransactionInfo, 0, 50)
	for i := 1; i <= 50; i++ {
		txs = append(txs, makeFeeStatsTx(t, 1000, int32(i), 200, 100))
	}
	srv := fakerpc.NewLedgerServer(
		[]protocol.LedgerInfo{makeFeeStatsLedger(t, 1000, 100, 1000)},
		fakerpc.WithMaxTransactionsLimit(fakerpc.DefaultMaxTransactionsLimit),
	)
	// Canned response with a full page of 50 transactions and no cursor.
	srv.SetTransactions(protocol.GetTransactionsResponse{
		Transactions: txs,
		Cursor:       "",
		LatestLedger: 1000,
		OldestLedger: 1000,
	})

	src, err := NewFeeStatsSource(srv, LedgerQuery{StartLedger: 1000, PageLimit: 50})
	if err != nil {
		t.Fatalf("NewFeeStatsSource() error = %v", err)
	}
	batch, err := src.Fetch(context.Background(), "")
	if err != nil {
		t.Fatalf("Fetch() error = %v", err)
	}
	if len(batch.Records) != 1 || !batch.Records[0].FeeStats.Truncated {
		t.Fatalf("expected Truncated=true when full page has empty cursor, got %+v", batch.Records)
	}
}
