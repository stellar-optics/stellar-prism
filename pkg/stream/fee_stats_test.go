package stream

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stellar/go-stellar-sdk/network"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/rpc"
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

func makeFeeStatsLedger(t testing.TB, seq, baseFee, maxTxSetSize uint32) protocol.LedgerInfo {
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

func makeFeeStatsTx(t testing.TB, seq uint32, appOrder int32, bid uint32, charged int64) protocol.TransactionInfo {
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

// countingFeeStatsClient wraps an rpc.Client and counts the RPC methods the
// fee-stats source calls, so tests can assert one getLedgers call per page.
type countingFeeStatsClient struct {
	rpc.Client
	ledgers       atomic.Int64
	transactions  atomic.Int64
	metadataBytes atomic.Int64
}

func (c *countingFeeStatsClient) GetLedgers(ctx context.Context, req protocol.GetLedgersRequest) (protocol.GetLedgersResponse, error) {
	c.ledgers.Add(1)
	resp, err := c.Client.GetLedgers(ctx, req)
	if err == nil {
		for _, l := range resp.Ledgers {
			c.metadataBytes.Add(int64(len(l.LedgerMetadata)))
		}
	}
	return resp, err
}

func (c *countingFeeStatsClient) GetTransactions(ctx context.Context, req protocol.GetTransactionsRequest) (protocol.GetTransactionsResponse, error) {
	c.transactions.Add(1)
	return c.Client.GetTransactions(ctx, req)
}

// makeFeeStatsSorobanTx builds a Soroban transaction with a declared resource
// fee bid and a V3 result meta carrying the charged resource fee.
func makeFeeStatsSorobanTx(t testing.TB, seq uint32, appOrder int32, bid uint32, resourceBid, charged, resourceCharged int64) protocol.TransactionInfo {
	t.Helper()
	env := xdr.TransactionEnvelope{
		Type: xdr.EnvelopeTypeEnvelopeTypeTx,
		V1: &xdr.TransactionV1Envelope{Tx: xdr.Transaction{
			SourceAccount: xdr.MuxedAccount{Type: xdr.CryptoKeyTypeKeyTypeEd25519, Ed25519: &xdr.Uint256{}},
			Fee:           xdr.Uint32(bid),
			SeqNum:        xdr.SequenceNumber(1_000_000 + appOrder),
			Cond:          xdr.Preconditions{Type: xdr.PreconditionTypePrecondNone},
			Memo:          xdr.Memo{Type: xdr.MemoTypeMemoNone},
			Operations:    []xdr.Operation{{Body: xdr.OperationBody{Type: xdr.OperationTypeInflation}}},
			Ext: xdr.TransactionExt{V: 1, SorobanData: &xdr.SorobanTransactionData{
				ResourceFee: xdr.Int64(resourceBid),
			}},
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
	meta := xdr.TransactionMeta{V: 3, V3: &xdr.TransactionMetaV3{
		SorobanMeta: &xdr.SorobanTransactionMeta{
			Ext: xdr.SorobanTransactionMetaExt{V: 1, V1: &xdr.SorobanTransactionMetaExtV1{
				TotalNonRefundableResourceFeeCharged: xdr.Int64(resourceCharged),
			}},
			ReturnValue: xdr.ScVal{Type: xdr.ScValTypeScvVoid},
		},
	}}
	metaXDR, err := xdr.MarshalBase64(meta)
	if err != nil {
		t.Fatalf("encoding result meta: %v", err)
	}
	return protocol.TransactionInfo{
		TransactionDetails: protocol.TransactionDetails{
			Status:           protocol.TransactionStatusSuccess,
			EnvelopeXDR:      envXDR,
			ResultXDR:        resXDR,
			ResultMetaXDR:    metaXDR,
			Ledger:           seq,
			ApplicationOrder: appOrder,
		},
	}
}

// encodeFeeStatsMetadata builds a base64 LedgerCloseMeta for the ledger's
// transactions. reverse lists TxSet envelopes in reverse apply order, which
// exercises hash-based pairing instead of positional pairing.
func encodeFeeStatsMetadata(t testing.TB, txs []protocol.TransactionInfo, version int32, reverse bool) string {
	t.Helper()
	envelopes := make([]xdr.TransactionEnvelope, len(txs))
	results := make([]ledgerTxResult, len(txs))
	for i, info := range txs {
		var env xdr.TransactionEnvelope
		if err := xdr.SafeUnmarshalBase64(info.EnvelopeXDR, &env); err != nil {
			t.Fatalf("decoding envelope: %v", err)
		}
		var res xdr.TransactionResult
		if err := xdr.SafeUnmarshalBase64(info.ResultXDR, &res); err != nil {
			t.Fatalf("decoding result: %v", err)
		}
		hash, err := network.HashTransactionInEnvelope(env, DefaultNetworkPassphrase)
		if err != nil {
			t.Fatalf("hashing envelope: %v", err)
		}
		meta := xdr.TransactionMeta{V: 0, Operations: &[]xdr.OperationMeta{}}
		if info.ResultMetaXDR != "" {
			if err := xdr.SafeUnmarshalBase64(info.ResultMetaXDR, &meta); err != nil {
				t.Fatalf("decoding result meta: %v", err)
			}
		}
		envelopes[i] = env
		results[i] = ledgerTxResult{
			result: xdr.TransactionResultPair{TransactionHash: xdr.Hash(hash), Result: res},
			meta:   meta,
		}
	}
	if reverse {
		for i, j := 0, len(envelopes)-1; i < j; i, j = i+1, j-1 {
			envelopes[i], envelopes[j] = envelopes[j], envelopes[i]
		}
	}
	var lcm xdr.LedgerCloseMeta
	switch version {
	case 0:
		tps := make([]xdr.TransactionResultMeta, len(results))
		for i, r := range results {
			tps[i] = xdr.TransactionResultMeta{Result: r.result, TxApplyProcessing: r.meta}
		}
		lcm = xdr.LedgerCloseMeta{V: 0, V0: &xdr.LedgerCloseMetaV0{
			TxSet:        xdr.TransactionSet{Txs: envelopes},
			TxProcessing: tps,
		}}
	case 1:
		tps := make([]xdr.TransactionResultMeta, len(results))
		for i, r := range results {
			tps[i] = xdr.TransactionResultMeta{Result: r.result, TxApplyProcessing: r.meta}
		}
		lcm = xdr.LedgerCloseMeta{V: 1, V1: &xdr.LedgerCloseMetaV1{
			TxSet:        feeStatsTestTxSet(envelopes),
			TxProcessing: tps,
		}}
	case 2:
		tps := make([]xdr.TransactionResultMetaV1, len(results))
		for i, r := range results {
			tps[i] = xdr.TransactionResultMetaV1{Result: r.result, TxApplyProcessing: r.meta}
		}
		lcm = xdr.LedgerCloseMeta{V: 2, V2: &xdr.LedgerCloseMetaV2{
			TxSet:        feeStatsTestTxSet(envelopes),
			TxProcessing: tps,
		}}
	default:
		t.Fatalf("unsupported ledger close meta version %d", version)
	}
	encoded, err := xdr.MarshalBase64(lcm)
	if err != nil {
		t.Fatalf("encoding ledger close meta: %v", err)
	}
	return encoded
}

func feeStatsTestTxSet(envelopes []xdr.TransactionEnvelope) xdr.GeneralizedTransactionSet {
	component := []xdr.TxSetComponent{{
		Type:                  xdr.TxSetComponentTypeTxsetCompTxsMaybeDiscountedFee,
		TxsMaybeDiscountedFee: &xdr.TxSetComponentTxsMaybeDiscountedFee{Txs: envelopes},
	}}
	return xdr.GeneralizedTransactionSet{V: 1, V1TxSet: &xdr.TransactionSetV1{
		Phases: []xdr.TransactionPhase{{V: 0, V0Components: &component}},
	}}
}

func TestFeeStatsSourceSingleRPCCallPerPageWithMetadata(t *testing.T) {
	t.Parallel()
	const pageSize = DefaultLedgerPageLimit
	ledgers := make([]protocol.LedgerInfo, 0, pageSize)
	for i := uint32(0); i < pageSize; i++ {
		seq := 1000 + i
		txs := []protocol.TransactionInfo{
			makeFeeStatsTx(t, seq, 1, 200, 100),
			makeFeeStatsTx(t, seq, 2, 400, 200),
		}
		li := makeFeeStatsLedger(t, seq, 100, 1000)
		li.LedgerMetadata = encodeFeeStatsMetadata(t, txs, 1, false)
		ledgers = append(ledgers, li)
	}
	srv := fakerpc.NewLedgerServer(ledgers, fakerpc.WithPageLimit(pageSize))
	client := &countingFeeStatsClient{Client: srv}
	src, err := NewFeeStatsSource(client, LedgerQuery{StartLedger: 1000, PageLimit: pageSize})
	if err != nil {
		t.Fatalf("NewFeeStatsSource() error = %v", err)
	}
	batch, err := src.Fetch(context.Background(), "")
	if err != nil {
		t.Fatalf("Fetch() error = %v", err)
	}
	if len(batch.Records) != pageSize {
		t.Fatalf("got %d records, want %d", len(batch.Records), pageSize)
	}
	for i, rec := range batch.Records {
		if rec.FeeStats == nil || rec.FeeStats.Transactions != 2 {
			t.Fatalf("record[%d] FeeStats = %+v, want 2 transactions", i, rec.FeeStats)
		}
	}
	if got := client.ledgers.Load(); got != 1 {
		t.Errorf("getLedgers calls = %d, want 1", got)
	}
	if got := client.transactions.Load(); got != 0 {
		t.Errorf("getTransactions calls = %d, want 0 when metadata is present", got)
	}
	if got := client.ledgers.Load() + client.transactions.Load(); got != 1 {
		t.Errorf("total RPC calls = %d, want exactly 1", got)
	}
}

func TestFeeStatsSourceFallsBackToTransactionsWithoutMetadata(t *testing.T) {
	t.Parallel()
	const ledgerCount = 3
	ledgers := make([]protocol.LedgerInfo, 0, ledgerCount)
	var txs []protocol.TransactionInfo
	for i := uint32(0); i < ledgerCount; i++ {
		seq := 2000 + i
		ledgers = append(ledgers, makeFeeStatsLedger(t, seq, 100, 1000))
		txs = append(txs,
			makeFeeStatsTx(t, seq, 1, 200, 100),
			makeFeeStatsTx(t, seq, 2, 400, 200),
		)
	}
	srv := fakerpc.NewLedgerServer(ledgers,
		fakerpc.WithTransactions(txs),
		fakerpc.WithMaxTransactionsLimit(fakerpc.DefaultMaxTransactionsLimit),
	)
	client := &countingFeeStatsClient{Client: srv}
	src, err := NewFeeStatsSource(client, LedgerQuery{StartLedger: 2000, PageLimit: 10})
	if err != nil {
		t.Fatalf("NewFeeStatsSource() error = %v", err)
	}
	batch, err := src.Fetch(context.Background(), "")
	if err != nil {
		t.Fatalf("Fetch() error = %v", err)
	}
	if len(batch.Records) != ledgerCount {
		t.Fatalf("got %d records, want %d", len(batch.Records), ledgerCount)
	}
	for i, rec := range batch.Records {
		if rec.FeeStats == nil || rec.FeeStats.Transactions != 2 {
			t.Fatalf("record[%d] FeeStats = %+v, want 2 transactions", i, rec.FeeStats)
		}
	}
	if got := client.ledgers.Load(); got != 1 {
		t.Errorf("getLedgers calls = %d, want 1", got)
	}
	if got := client.transactions.Load(); got != ledgerCount {
		t.Errorf("getTransactions calls = %d, want one per ledger (%d)", got, ledgerCount)
	}
}

func feeStatsEqualityFixture(t testing.TB) ([]protocol.LedgerInfo, map[uint32][]protocol.TransactionInfo, []protocol.TransactionInfo) {
	t.Helper()
	headers := []protocol.LedgerInfo{
		makeFeeStatsLedger(t, 1000, 100, 50),
		makeFeeStatsLedger(t, 1001, 100, 10),
	}
	byLedger := map[uint32][]protocol.TransactionInfo{
		1000: {
			makeFeeStatsTx(t, 1000, 1, 100, 100),
			makeFeeStatsTx(t, 1000, 2, 1000, 200),
			makeFeeStatsSorobanTx(t, 1000, 3, 50_100, 50_000, 30_100, 30_000),
		},
	}
	surge := []int64{150, 150, 150, 200, 200, 200, 200, 300, 400, 1000}
	for i, charged := range surge {
		byLedger[1001] = append(byLedger[1001], makeFeeStatsTx(t, 1001, int32(i+1), uint32(charged*2), charged))
	}
	var all []protocol.TransactionInfo
	for _, seq := range []uint32{1000, 1001} {
		all = append(all, byLedger[seq]...)
	}
	return headers, byLedger, all
}

func TestFeeStatsMetadataMatchesTransactionsFallback(t *testing.T) {
	t.Parallel()
	for _, version := range []int32{0, 1, 2} {
		for _, reverse := range []bool{false, true} {
			t.Run(fmt.Sprintf("v%d-reverse=%v", version, reverse), func(t *testing.T) {
				t.Parallel()
				headers, byLedger, all := feeStatsEqualityFixture(t)

				fallbackSrv := fakerpc.NewLedgerServer(headers,
					fakerpc.WithTransactions(all),
					fakerpc.WithMaxTransactionsLimit(fakerpc.DefaultMaxTransactionsLimit),
				)
				fallbackSrc, err := NewFeeStatsSource(fallbackSrv, LedgerQuery{StartLedger: 1000, PageLimit: 50})
				if err != nil {
					t.Fatalf("NewFeeStatsSource(fallback) error = %v", err)
				}
				fallbackBatch, err := fallbackSrc.Fetch(context.Background(), "")
				if err != nil {
					t.Fatalf("Fetch(fallback) error = %v", err)
				}

				metaLedgers := make([]protocol.LedgerInfo, len(headers))
				copy(metaLedgers, headers)
				for i := range metaLedgers {
					li := metaLedgers[i]
					li.LedgerMetadata = encodeFeeStatsMetadata(t, byLedger[li.Sequence], version, reverse)
					metaLedgers[i] = li
				}
				srv := fakerpc.NewLedgerServer(metaLedgers)
				client := &countingFeeStatsClient{Client: srv}
				metaSrc, err := NewFeeStatsSource(client, LedgerQuery{StartLedger: 1000, PageLimit: 50})
				if err != nil {
					t.Fatalf("NewFeeStatsSource(metadata) error = %v", err)
				}
				metaBatch, err := metaSrc.Fetch(context.Background(), "")
				if err != nil {
					t.Fatalf("Fetch(metadata) error = %v", err)
				}
				if got := client.transactions.Load(); got != 0 {
					t.Errorf("getTransactions calls = %d, want 0", got)
				}
				if !reflect.DeepEqual(metaBatch.Records, fallbackBatch.Records) {
					t.Fatalf("metadata records differ from transactions fallback:\nmetadata: %+v\nfallback: %+v", metaBatch.Records, fallbackBatch.Records)
				}
			})
		}
	}
}

func BenchmarkFeeStatsSourceMetadataPage(b *testing.B) {
	const pageSize = 50
	const txsPerLedger = 10
	ledgers := make([]protocol.LedgerInfo, 0, pageSize)
	for i := 0; i < pageSize; i++ {
		seq := uint32(1000 + i)
		txs := make([]protocol.TransactionInfo, 0, txsPerLedger)
		for j := 0; j < txsPerLedger; j++ {
			bid := uint32(100 * (j + 1))
			txs = append(txs, makeFeeStatsTx(b, seq, int32(j+1), bid, int64(bid)))
		}
		li := makeFeeStatsLedger(b, seq, 100, 1000)
		li.LedgerMetadata = encodeFeeStatsMetadata(b, txs, 1, false)
		ledgers = append(ledgers, li)
	}
	srv := fakerpc.NewLedgerServer(ledgers, fakerpc.WithPageLimit(pageSize))
	client := &countingFeeStatsClient{Client: srv}
	src, err := NewFeeStatsSource(client, LedgerQuery{StartLedger: 1000, PageLimit: pageSize})
	if err != nil {
		b.Fatalf("NewFeeStatsSource() error = %v", err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		client.ledgers.Store(0)
		client.transactions.Store(0)
		client.metadataBytes.Store(0)
		batch, err := src.Fetch(ctx, "")
		if err != nil {
			b.Fatalf("Fetch() error = %v", err)
		}
		if len(batch.Records) != pageSize {
			b.Fatalf("got %d records, want %d", len(batch.Records), pageSize)
		}
	}
	b.StopTimer()
	bytesOnPage := client.metadataBytes.Load()
	b.ReportMetric(float64(client.ledgers.Load()), "getLedgers/op")
	b.ReportMetric(float64(client.transactions.Load()), "getTransactions/op")
	b.ReportMetric(float64(bytesOnPage), "metadata-bytes/op")
	if pageSize > 0 {
		b.ReportMetric(float64(bytesOnPage)/float64(pageSize), "metadata-bytes/ledger")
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
