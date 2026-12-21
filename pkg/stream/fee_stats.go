package stream

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/stellar/go-stellar-sdk/network"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-prism/pkg/rpc"
)

// FeeStatsSource streams one fee-market summary per closed ledger.
//
// For each ledger it reads the header (base fee, base reserve, capacity) and
// the ledger's transactions, and derives:
//
//   - InclusionFeeCharged and InclusionFeeBid: nearest-rank percentiles of
//     the per-operation inclusion fee, one sample per transaction, with
//     Soroban resource fees removed so classic and Soroban fees compare;
//   - CapacityUsage: classic operations over the header's MaxTxSetSize;
//   - SurgePricing: true when the classic lane is full, or when every
//     transaction paid more than the base fee per operation.
//
// The methodology, the payload schema and client fee recipes are documented
// in docs/guides/fee_stats_streaming.md; keep that guide in step with any
// change to the derivation here.
// MaxFeeStatsTransactionPageLimit is the maximum page size requested from
// getTransactions per call, matching stellar-rpc's default max-transactions-limit.
const MaxFeeStatsTransactionPageLimit = 200

const defaultMaxFeeStatsTxPages = 1000

type FeeStatsSource struct {
	client      rpc.Client
	ledgers     *LedgerSource
	window      map[uint32][]int64
	txPageLimit uint
	maxTxPages  int
}

func NewFeeStatsSource(client rpc.Client, q LedgerQuery) (*FeeStatsSource, error) {
	if client == nil {
		return nil, fmt.Errorf("fee stats source: rpc client is required")
	}
	txPageLimit := uint(MaxFeeStatsTransactionPageLimit)
	if q.PageLimit > 0 && q.PageLimit < txPageLimit {
		txPageLimit = q.PageLimit
	}
	return &FeeStatsSource{
		client:      client,
		ledgers:     NewLedgerSource(client, q),
		window:      make(map[uint32][]int64),
		txPageLimit: txPageLimit,
		maxTxPages:  defaultMaxFeeStatsTxPages,
	}, nil
}
func (s *FeeStatsSource) Name() string { return "fee_stats" }
func (s *FeeStatsSource) Rewind(ledger uint32) {
	s.ledgers.Rewind(ledger)
	for seq := range s.window {
		if seq >= ledger {
			delete(s.window, seq)
		}
	}
}
func (s *FeeStatsSource) CursorLedger(cursor string) (uint32, bool) {
	return s.ledgers.CursorLedger(cursor)
}

func (s *FeeStatsSource) Fetch(ctx context.Context, cursor string) (Batch, error) {
	b, err := s.ledgers.Fetch(ctx, cursor)
	if err != nil {
		return Batch{}, err
	}
	out := Batch{Records: make([]Record, 0, len(b.Records)), NextCursor: b.NextCursor, Latest: b.Latest, LatestCloseTime: b.LatestCloseTime, Oldest: b.Oldest, Full: b.Full}
	for _, ledger := range b.Records {
		if ledger.Close == nil || ledger.Close.HeaderXDR == "" {
			continue
		}
		var header xdr.LedgerHeaderHistoryEntry
		if err := xdr.SafeUnmarshalBase64(ledger.Close.HeaderXDR, &header); err != nil {
			return Batch{}, fmt.Errorf("fee stats source: ledger %d header: %w", ledger.Sequence, err)
		}
		var txs []feeLedgerTx
		var truncated bool
		if metadata := strings.TrimSpace(ledger.Close.MetadataXDR); metadata != "" {
			txs, err = feeLedgerTxsFromMetadata(metadata)
			if err != nil {
				return Batch{}, fmt.Errorf("fee stats source: ledger %d metadata: %w", ledger.Sequence, err)
			}
		} else {
			infos, t, err := s.fetchLedgerTransactions(ctx, ledger.Sequence)
			if err != nil {
				return Batch{}, fmt.Errorf("fee stats source: ledger %d transactions: %w", ledger.Sequence, err)
			}
			truncated = t
			txs = feeLedgerTxsFromInfos(infos)
		}
		fees, samples, resourceFee, feeBid := feeSamplesFromLedgerTxs(txs)
		s.window[ledger.Sequence] = fees
		if len(s.window) > 50 {
			var seqs []uint32
			for seq := range s.window {
				seqs = append(seqs, seq)
			}
			sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
			for _, seq := range seqs[:len(seqs)-50] {
				delete(s.window, seq)
			}
		}
		stats := &FeeStats{BaseFee: uint32(header.Header.BaseFee), BaseReserve: uint32(header.Header.BaseReserve), FeePool: int64(header.Header.FeePool), CoinsInCirculation: int64(header.Header.TotalCoins), Transactions: uint32(len(fees)), SorobanResourceFee: resourceFee, SorobanFeeBid: feeBid, Truncated: truncated}
		stats.AverageFee10 = averageFees(s.window, 10)
		stats.AverageFee50 = averageFees(s.window, 50)
		summarizeFeeMarket(stats, uint32(header.Header.MaxTxSetSize), samples)
		out.Records = append(out.Records, Record{ID: fmt.Sprintf("%010d", ledger.Sequence), Sequence: ledger.Sequence, Time: ledger.Time, Kind: KindFeeStats, FeeStats: stats})
	}
	return out, nil
}

func (s *FeeStatsSource) fetchLedgerTransactions(ctx context.Context, seq uint32) ([]protocol.TransactionInfo, bool, error) {
	limit := s.txPageLimit
	if limit == 0 || limit > MaxFeeStatsTransactionPageLimit {
		limit = MaxFeeStatsTransactionPageLimit
	}
	maxPages := s.maxTxPages
	if maxPages <= 0 {
		maxPages = defaultMaxFeeStatsTxPages
	}

	req := protocol.GetTransactionsRequest{
		StartLedger: seq,
		Pagination:  &protocol.LedgerPaginationOptions{Limit: limit},
	}

	var out []protocol.TransactionInfo
	var prevCursor string
	for page := 0; page < maxPages; page++ {
		resp, err := s.client.GetTransactions(ctx, req)
		if err != nil {
			return nil, false, err
		}
		if len(resp.Transactions) == 0 {
			return out, false, nil
		}
		sawLater := false
		for _, tx := range resp.Transactions {
			if tx.Ledger < seq {
				continue
			}
			if tx.Ledger > seq {
				sawLater = true
				break
			}
			out = append(out, tx)
		}
		if sawLater {
			return out, false, nil
		}
		if uint(len(resp.Transactions)) < limit {
			return out, false, nil
		}
		if resp.Cursor == "" || resp.Cursor == prevCursor {
			return out, true, nil
		}
		prevCursor = resp.Cursor
		req = protocol.GetTransactionsRequest{
			Pagination: &protocol.LedgerPaginationOptions{
				Cursor: resp.Cursor,
				Limit:  limit,
			},
		}
	}
	return out, true, nil
}

// feeLedgerTx is one ledger transaction's fee-relevant inputs, decoded from
// either getTransactions or the ledger close metadata embedded in getLedgers.
// The optional fields stay false when the corresponding XDR is missing or
// malformed, matching the previous getTransactions behaviour.
type feeLedgerTx struct {
	envelope    xdr.TransactionEnvelope
	hasEnvelope bool
	result      xdr.TransactionResult
	hasResult   bool
	meta        xdr.TransactionMeta
}

// feeLedgerTxsFromInfos decodes transaction rows returned by getTransactions.
func feeLedgerTxsFromInfos(infos []protocol.TransactionInfo) []feeLedgerTx {
	out := make([]feeLedgerTx, 0, len(infos))
	for _, info := range infos {
		tx := feeLedgerTx{}
		if info.EnvelopeXDR != "" && xdr.SafeUnmarshalBase64(info.EnvelopeXDR, &tx.envelope) == nil {
			tx.hasEnvelope = true
		}
		if info.ResultXDR != "" && xdr.SafeUnmarshalBase64(info.ResultXDR, &tx.result) == nil {
			tx.hasResult = true
		}
		if info.ResultMetaXDR != "" {
			_ = xdr.SafeUnmarshalBase64(info.ResultMetaXDR, &tx.meta)
		}
		out = append(out, tx)
	}
	return out
}

// ledgerTxResult is one entry of a LedgerCloseMeta's TxProcessing list.
type ledgerTxResult struct {
	result xdr.TransactionResultPair
	meta   xdr.TransactionMeta
}

// feeLedgerTxsFromMetadata decodes a base64 LedgerCloseMeta (from
// getLedgers metadataXdr), pairs its TxSet envelopes with its TxProcessing
// results, and returns the same per-transaction inputs as getTransactions.
func feeLedgerTxsFromMetadata(metadata string) ([]feeLedgerTx, error) {
	var lcm xdr.LedgerCloseMeta
	if err := xdr.SafeUnmarshalBase64(metadata, &lcm); err != nil {
		return nil, fmt.Errorf("decode ledger close meta: %w", err)
	}
	envelopes, err := ledgerCloseMetaEnvelopes(lcm)
	if err != nil {
		return nil, err
	}
	results, err := ledgerCloseMetaTxResults(lcm)
	if err != nil {
		return nil, err
	}
	order := pairEnvelopes(envelopes, results)
	out := make([]feeLedgerTx, len(results))
	for i, res := range results {
		out[i] = feeLedgerTx{result: res.result.Result, hasResult: true, meta: res.meta}
		if j := order[i]; j >= 0 && j < len(envelopes) {
			out[i].envelope = envelopes[j]
			out[i].hasEnvelope = true
		}
	}
	return out, nil
}

// pairEnvelopes returns, for each TxProcessing result, the index of its
// envelope in the flattened TxSet. TxSet envelopes are in agreed-set order and
// TxProcessing in apply order, so pairing uses transaction hashes when a known
// network passphrase matches; otherwise it falls back to positional pairing.
func pairEnvelopes(envelopes []xdr.TransactionEnvelope, results []ledgerTxResult) []int {
	if order, ok := pairEnvelopesByHash(envelopes, results); ok {
		return order
	}
	order := make([]int, len(results))
	for i := range order {
		order[i] = i
		if i >= len(envelopes) {
			order[i] = -1
		}
	}
	return order
}

func pairEnvelopesByHash(envelopes []xdr.TransactionEnvelope, results []ledgerTxResult) ([]int, bool) {
	passphrases := []string{
		network.TestNetworkPassphrase,
		network.PublicNetworkPassphrase,
		network.FutureNetworkPassphrase,
	}
	for _, passphrase := range passphrases {
		byHash := make(map[xdr.Hash][]int, len(envelopes))
		for i, env := range envelopes {
			if hash, ok := hashEnvelope(env, passphrase); ok {
				byHash[hash] = append(byHash[hash], i)
			}
		}
		used := make(map[int]bool, len(envelopes))
		order := make([]int, len(results))
		matched := true
		for i, res := range results {
			picked := -1
			for _, idx := range byHash[res.result.TransactionHash] {
				if !used[idx] {
					picked = idx
					break
				}
			}
			if picked < 0 {
				matched = false
				break
			}
			used[picked] = true
			order[i] = picked
		}
		if matched {
			return order, true
		}
	}
	return nil, false
}

func hashEnvelope(env xdr.TransactionEnvelope, passphrase string) (hash xdr.Hash, ok bool) {
	defer func() {
		if recover() != nil {
			hash, ok = xdr.Hash{}, false
		}
	}()
	raw, err := network.HashTransactionInEnvelope(env, passphrase)
	if err != nil {
		return xdr.Hash{}, false
	}
	return xdr.Hash(raw), true
}

func ledgerCloseMetaEnvelopes(lcm xdr.LedgerCloseMeta) ([]xdr.TransactionEnvelope, error) {
	switch lcm.V {
	case 0:
		if lcm.V0 == nil {
			return nil, fmt.Errorf("ledger close meta v0 is missing")
		}
		return lcm.V0.TxSet.Txs, nil
	case 1:
		if lcm.V1 == nil {
			return nil, fmt.Errorf("ledger close meta v1 is missing")
		}
		return generalizedTxSetEnvelopes(lcm.V1.TxSet)
	case 2:
		if lcm.V2 == nil {
			return nil, fmt.Errorf("ledger close meta v2 is missing")
		}
		return generalizedTxSetEnvelopes(lcm.V2.TxSet)
	default:
		return nil, fmt.Errorf("unsupported ledger close meta version %d", lcm.V)
	}
}

func generalizedTxSetEnvelopes(set xdr.GeneralizedTransactionSet) ([]xdr.TransactionEnvelope, error) {
	if set.V != 1 || set.V1TxSet == nil {
		return nil, fmt.Errorf("unsupported generalized transaction set version %d", set.V)
	}
	var out []xdr.TransactionEnvelope
	for _, phase := range set.V1TxSet.Phases {
		switch phase.V {
		case 0:
			if phase.V0Components == nil {
				continue
			}
			for _, comp := range *phase.V0Components {
				if comp.TxsMaybeDiscountedFee == nil {
					continue
				}
				out = append(out, comp.TxsMaybeDiscountedFee.Txs...)
			}
		case 1:
			if phase.ParallelTxsComponent == nil {
				continue
			}
			for _, stage := range phase.ParallelTxsComponent.ExecutionStages {
				for _, cluster := range stage {
					out = append(out, []xdr.TransactionEnvelope(cluster)...)
				}
			}
		default:
			return nil, fmt.Errorf("unsupported transaction phase version %d", phase.V)
		}
	}
	return out, nil
}

func ledgerCloseMetaTxResults(lcm xdr.LedgerCloseMeta) ([]ledgerTxResult, error) {
	switch lcm.V {
	case 0:
		if lcm.V0 == nil {
			return nil, fmt.Errorf("ledger close meta v0 is missing")
		}
		out := make([]ledgerTxResult, len(lcm.V0.TxProcessing))
		for i, tp := range lcm.V0.TxProcessing {
			out[i] = ledgerTxResult{result: tp.Result, meta: tp.TxApplyProcessing}
		}
		return out, nil
	case 1:
		if lcm.V1 == nil {
			return nil, fmt.Errorf("ledger close meta v1 is missing")
		}
		out := make([]ledgerTxResult, len(lcm.V1.TxProcessing))
		for i, tp := range lcm.V1.TxProcessing {
			out[i] = ledgerTxResult{result: tp.Result, meta: tp.TxApplyProcessing}
		}
		return out, nil
	case 2:
		if lcm.V2 == nil {
			return nil, fmt.Errorf("ledger close meta v2 is missing")
		}
		out := make([]ledgerTxResult, len(lcm.V2.TxProcessing))
		for i, tp := range lcm.V2.TxProcessing {
			out[i] = ledgerTxResult{result: tp.Result, meta: tp.TxApplyProcessing}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported ledger close meta version %d", lcm.V)
	}
}

// feeSamplesFromLedgerTxs derives the per-transaction fee samples and totals
// from decoded ledger transactions.
func feeSamplesFromLedgerTxs(txs []feeLedgerTx) (fees []int64, samples []feeSample, resourceFee, feeBid int64) {
	for _, tx := range txs {
		sample := feeSample{charged: -1}
		if tx.hasResult {
			fees = append(fees, int64(tx.result.FeeCharged))
			sample.charged = int64(tx.result.FeeCharged)
		}
		txResourceFee := sorobanResourceFeeFromMeta(tx.meta)
		resourceFee += txResourceFee
		sample.resourceCharged = txResourceFee
		if tx.hasEnvelope {
			if t, ok := envelopeTransaction(tx.envelope); ok {
				if sd, ok := t.Ext.GetSorobanData(); ok {
					feeBid += int64(sd.ResourceFee)
					sample.soroban = true
					sample.resourceBid = int64(sd.ResourceFee)
				}
			}
			sample.ops, sample.bid = envelopeFeeTerms(tx.envelope)
		}
		samples = append(samples, sample)
	}
	return fees, samples, resourceFee, feeBid
}

func sorobanResourceFeeFromMeta(meta xdr.TransactionMeta) int64 {
	var ext xdr.SorobanTransactionMetaExt
	if meta.V == 3 && meta.V3 != nil && meta.V3.SorobanMeta != nil {
		ext = meta.V3.SorobanMeta.Ext
	}
	if meta.V == 4 && meta.V4 != nil && meta.V4.SorobanMeta != nil {
		ext = meta.V4.SorobanMeta.Ext
	}
	if ext.V == 1 && ext.V1 != nil {
		return int64(ext.V1.TotalNonRefundableResourceFeeCharged + ext.V1.TotalRefundableResourceFeeCharged)
	}
	return 0
}

func averageFees(samples map[uint32][]int64, ledgers int) float64 {
	var sum int64
	var n int
	seqs := make([]uint32, 0, len(samples))
	for seq := range samples {
		seqs = append(seqs, seq)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] > seqs[j] })
	if len(seqs) > ledgers {
		seqs = seqs[:ledgers]
	}
	for _, seq := range seqs {
		for _, fee := range samples[seq] {
			sum += fee
			n++
		}
	}
	if n == 0 {
		return 0
	}
	return float64(sum) / float64(n)
}

func envelopeTransaction(e xdr.TransactionEnvelope) (xdr.Transaction, bool) {
	switch e.Type {
	case xdr.EnvelopeTypeEnvelopeTypeTx:
		if e.V1 != nil {
			return e.V1.Tx, true
		}
	case xdr.EnvelopeTypeEnvelopeTypeTxFeeBump:
		if e.FeeBump != nil && e.FeeBump.Tx.InnerTx.V1 != nil {
			return e.FeeBump.Tx.InnerTx.V1.Tx, true
		}
	}
	return xdr.Transaction{}, false
}

// feeSample is one transaction's contribution to a ledger's fee
// distributions.
type feeSample struct {
	// ops is the operation count fees are divided by: the transaction's
	// operations, plus one for a fee-bump wrapper. Zero means the envelope
	// could not be read, and the sample is skipped.
	ops int64
	// bid is the envelope's total fee bid; the outer fee for a fee bump.
	bid int64
	// charged is the fee charged, from the result. -1 means unknown.
	charged int64
	// soroban marks a transaction carrying Soroban resource data.
	soroban bool
	// resourceBid is the Soroban resource fee the envelope declared.
	resourceBid int64
	// resourceCharged is the Soroban resource fee actually charged.
	resourceCharged int64
}

// envelopeFeeTerms returns the operation count fees are divided by and the
// total fee bid. A fee bump counts as one extra operation, which is how the
// network prices it.
func envelopeFeeTerms(e xdr.TransactionEnvelope) (ops, bid int64) {
	switch e.Type {
	case xdr.EnvelopeTypeEnvelopeTypeTx:
		if e.V1 != nil {
			return int64(len(e.V1.Tx.Operations)), int64(e.V1.Tx.Fee)
		}
	case xdr.EnvelopeTypeEnvelopeTypeTxV0:
		if e.V0 != nil {
			return int64(len(e.V0.Tx.Operations)), int64(e.V0.Tx.Fee)
		}
	case xdr.EnvelopeTypeEnvelopeTypeTxFeeBump:
		if e.FeeBump != nil && e.FeeBump.Tx.InnerTx.V1 != nil {
			return int64(len(e.FeeBump.Tx.InnerTx.V1.Tx.Operations)) + 1, int64(e.FeeBump.Tx.Fee)
		}
	}
	return 0, 0
}

// summarizeFeeMarket fills the capacity, distribution and surge fields of
// stats from one ledger's samples. stats.BaseFee must already be set.
//
// Each transaction contributes one per-operation value to each distribution:
// its inclusion fee (the fee with any Soroban resource fee removed) divided
// by its operation count, rounded down as the network rounds.
func summarizeFeeMarket(stats *FeeStats, maxTxSetSize uint32, samples []feeSample) {
	stats.MaxTxSetSize = maxTxSetSize
	var charged, bids []int64
	for _, s := range samples {
		if s.ops <= 0 {
			continue
		}
		stats.Operations += uint32(s.ops)
		if !s.soroban {
			stats.ClassicOperations += uint32(s.ops)
		}
		if s.charged >= 0 {
			inclusion := s.charged
			if s.soroban {
				inclusion -= s.resourceCharged
			}
			charged = append(charged, max(inclusion, 0)/s.ops)
		}
		bid := s.bid
		if s.soroban {
			bid -= s.resourceBid
		}
		bids = append(bids, max(bid, 0)/s.ops)
	}
	if maxTxSetSize > 0 {
		stats.CapacityUsage = float64(stats.ClassicOperations) / float64(maxTxSetSize)
	}
	stats.InclusionFeeCharged = feeDistribution(charged)
	stats.InclusionFeeBid = feeDistribution(bids)
	stats.SurgePricing, stats.SurgeReason = surgePricing(stats.BaseFee, stats.CapacityUsage, stats.InclusionFeeCharged)
}

// surgePricing derives the surge flag from the two signals a closed ledger
// carries:
//
//   - capacity: the classic lane reached the header's MaxTxSetSize, so more
//     was competing for inclusion than fitted;
//   - fee: even the cheapest transaction paid more than the base fee per
//     operation. Outside surge pricing the network charges every included
//     transaction exactly the base fee, so this only happens when bids
//     compete.
func surgePricing(baseFee uint32, capacityUsage float64, charged *FeeDistribution) (bool, string) {
	var reasons []string
	if capacityUsage >= 1 {
		reasons = append(reasons, SurgeReasonCapacity)
	}
	if charged != nil && baseFee > 0 && charged.Min > int64(baseFee) {
		reasons = append(reasons, SurgeReasonFee)
	}
	return len(reasons) > 0, strings.Join(reasons, "+")
}

// feeDistribution summarises values, or returns nil when there are none.
func feeDistribution(values []int64) *FeeDistribution {
	if len(values) == 0 {
		return nil
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	return &FeeDistribution{
		Min:  sorted[0],
		Mode: modeOf(sorted),
		P10:  nearestRank(sorted, 10),
		P50:  nearestRank(sorted, 50),
		P90:  nearestRank(sorted, 90),
		P95:  nearestRank(sorted, 95),
		P99:  nearestRank(sorted, 99),
		Max:  sorted[len(sorted)-1],
	}
}

// nearestRank returns the p-th percentile of an ascending slice by the
// nearest-rank method: the value at 1-based rank ceil(p/100 * n). It always
// returns an observed value, never an interpolation.
func nearestRank(sorted []int64, p int) int64 {
	rank := (p*len(sorted) + 99) / 100
	if rank < 1 {
		rank = 1
	}
	return sorted[rank-1]
}

// modeOf returns the most frequent value of an ascending slice; on a tie the
// smallest such value wins, so the result is deterministic.
func modeOf(sorted []int64) int64 {
	best, bestRun := sorted[0], 0
	for i := 0; i < len(sorted); {
		j := i
		for j < len(sorted) && sorted[j] == sorted[i] {
			j++
		}
		if run := j - i; run > bestRun {
			best, bestRun = sorted[i], run
		}
		i = j
	}
	return best
}
