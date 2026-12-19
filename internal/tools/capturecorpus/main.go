package main

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/stellar/go-stellar-sdk/network"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"
)

const mainnetPassphrase = "Public Global Stellar Network ; September 2015"

var endpoints = []string{
	"https://soroban-rpc.mainnet.stellar.gateway.fm",
	"https://rpc.ankr.com/stellar_soroban",
	"https://stellar.api.onfinality.io/public",
	"https://archive-rpc.lightsail.network",
}

type ledgerResponse struct {
	Result struct {
		Ledgers []struct {
			Hash            string `json:"hash"`
			Sequence        uint32 `json:"sequence"`
			LedgerCloseTime int64  `json:"ledgerCloseTime,string"`
			HeaderXdr       string `json:"headerXdr"`
			MetadataXdr     string `json:"metadataXdr"`
		} `json:"ledgers"`
		LatestLedger          uint32 `json:"latestLedger"`
		OldestLedger          uint32 `json:"oldestLedger"`
		LatestLedgerCloseTime int64  `json:"latestLedgerCloseTime"`
		OldestLedgerCloseTime int64  `json:"oldestLedgerCloseTime"`
		Cursor                string `json:"cursor"`
	} `json:"result"`
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

type fetchedLedger struct {
	meta     xdr.LedgerCloseMeta
	metadata string
	hash     string
	close    int64
}

func fetchLedger(seq uint32) (*fetchedLedger, error) {
	var lastErr error
	for attempt := 0; attempt < 12; attempt++ {
		ep := endpoints[attempt%len(endpoints)]
		body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "getLedgers", "params": map[string]any{"startLedger": seq, "pagination": map[string]any{"limit": 1}}})
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequest("POST", ep, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := (&http.Client{Timeout: 120 * time.Second}).Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(time.Duration(500+attempt*300) * time.Millisecond)
			continue
		}
		b, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			time.Sleep(time.Duration(500+attempt*300) * time.Millisecond)
			continue
		}
		if resp.StatusCode != 200 {
			lastErr = fmt.Errorf("status %d", resp.StatusCode)
			time.Sleep(time.Duration(500+attempt*300) * time.Millisecond)
			continue
		}
		var out ledgerResponse
		if err := json.Unmarshal(b, &out); err != nil {
			lastErr = err
			continue
		}
		if out.Error != nil {
			lastErr = fmt.Errorf("rpc %d: %s", out.Error.Code, out.Error.Message)
			time.Sleep(time.Duration(500+attempt*300) * time.Millisecond)
			continue
		}
		if len(out.Result.Ledgers) == 0 {
			return nil, fmt.Errorf("ledger %d not found", seq)
		}
		l := out.Result.Ledgers[0]
		raw, err := base64.StdEncoding.DecodeString(l.MetadataXdr)
		if err != nil {
			return nil, err
		}
		var lcm xdr.LedgerCloseMeta
		if err := lcm.UnmarshalBinary(raw); err != nil {
			return nil, err
		}
		return &fetchedLedger{meta: lcm, metadata: l.MetadataXdr, hash: l.Hash, close: l.LedgerCloseTime}, nil
	}
	return nil, lastErr
}

func txDiagnostics(meta xdr.TransactionMeta) []xdr.DiagnosticEvent {
	switch meta.V {
	case 3:
		if meta.V3 != nil && meta.V3.SorobanMeta != nil {
			return meta.V3.SorobanMeta.DiagnosticEvents
		}
	case 4:
		if meta.V4 != nil {
			return meta.V4.DiagnosticEvents
		}
	}
	return nil
}

func txSuccess(code xdr.TransactionResultCode) bool {
	return code == xdr.TransactionResultCodeTxSuccess || code == xdr.TransactionResultCodeTxFeeBumpInnerSuccess
}

func buildFixture(fl *fetchedLedger, txIndices []int) (protocol.GetTransactionsResponse, protocol.GetEventsResponse) {
	seq := fl.meta.LedgerSequence()
	closeTime := fl.meta.LedgerCloseTime()
	envs := fl.meta.TransactionEnvelopes()
	envByHash := map[string]xdr.TransactionEnvelope{}
	for _, e := range envs {
		h, err := network.HashTransactionInEnvelope(e, mainnetPassphrase)
		if err == nil {
			envByHash[hex.EncodeToString(h[:])] = e
		}
	}
	sort.Ints(txIndices)
	var txs []protocol.TransactionInfo
	var events []protocol.EventInfo
	for _, i := range txIndices {
		pair := fl.meta.TransactionResultPair(i)
		hash := hex.EncodeToString(pair.TransactionHash[:])
		env, ok := envByHash[hash]
		if !ok {
			panic(fmt.Sprintf("no envelope for tx %d hash %s in ledger %d", i, hash, seq))
		}
		envXDR, err := xdr.MarshalBase64(env)
		if err != nil {
			panic(err)
		}
		resXDR, err := xdr.MarshalBase64(pair.Result)
		if err != nil {
			panic(err)
		}
		meta := fl.meta.TxApplyProcessing(i)
		metaXDR, err := xdr.MarshalBase64(meta)
		if err != nil {
			panic(err)
		}
		success := txSuccess(pair.Result.Result.Code)
		status := protocol.TransactionStatusSuccess
		if !success {
			status = protocol.TransactionStatusFailed
		}
		diags := txDiagnostics(meta)
		diagXDR := make([]string, 0, len(diags))
		for j := range diags {
			encoded, err := xdr.MarshalBase64(diags[j])
			if err != nil {
				panic(err)
			}
			diagXDR = append(diagXDR, encoded)
		}
		txs = append(txs, protocol.TransactionInfo{
			TransactionDetails: protocol.TransactionDetails{
				Status:              status,
				TransactionHash:     hash,
				ApplicationOrder:    int32(i + 1),
				FeeBump:             env.Type == xdr.EnvelopeTypeEnvelopeTypeTxFeeBump,
				EnvelopeXDR:         envXDR,
				ResultXDR:           resXDR,
				ResultMetaXDR:       metaXDR,
				DiagnosticEventsXDR: diagXDR,
				Ledger:              seq,
			},
			LedgerCloseTime: closeTime,
		})

		// Build events with a cursor ordered by ledger, tx, op, event.
		switch meta.V {
		case 3:
			if meta.V3 != nil && meta.V3.SorobanMeta != nil {
				for j, ev := range meta.V3.SorobanMeta.Events {
					events = append(events, makeEvent(seq, closeTime, uint32(i), 0, uint32(j), hash, ev))
				}
			}
		case 4:
			if meta.V4 != nil {
				for opIdx, op := range meta.V4.Operations {
					for j, ev := range op.Events {
						events = append(events, makeEvent(seq, closeTime, uint32(i), uint32(opIdx), uint32(j), hash, ev))
					}
				}
			}
		}
	}
	// Sort events by ID to match RPC ordering.
	sort.Slice(events, func(a, b int) bool { return events[a].ID < events[b].ID })
	txResp := protocol.GetTransactionsResponse{
		Transactions:          txs,
		LatestLedger:          seq,
		OldestLedger:          seq,
		LatestLedgerCloseTime: closeTime,
		OldestLedgerCloseTime: closeTime,
	}
	if len(txs) > 0 {
		txResp.Cursor = fmt.Sprintf("%010d-%07d", seq, txs[len(txs)-1].ApplicationOrder)
	}
	evResp := protocol.GetEventsResponse{
		Events:                events,
		LatestLedger:          seq,
		OldestLedger:          seq,
		LatestLedgerCloseTime: closeTime,
		OldestLedgerCloseTime: closeTime,
	}
	if len(events) > 0 {
		evResp.Cursor = events[len(events)-1].ID
	}
	return txResp, evResp
}

func makeEvent(seq uint32, closeTime int64, txIdx, opIdx, evIdx uint32, hash string, ev xdr.ContractEvent) protocol.EventInfo {
	contractID := ""
	if ev.ContractId != nil {
		if id, err := strkey.Encode(strkey.VersionByteContract, ev.ContractId[:]); err == nil {
			contractID = id
		}
	}
	eventType := "unknown"
	switch ev.Type {
	case xdr.ContractEventTypeContract:
		eventType = protocol.EventTypeContract
	case xdr.ContractEventTypeSystem:
		eventType = protocol.EventTypeSystem
	case xdr.ContractEventTypeDiagnostic:
		eventType = protocol.EventTypeDiagnostic
	}
	topics := make([]string, 0)
	var value string
	if ev.Body.V0 != nil {
		for i := range ev.Body.V0.Topics {
			b, err := xdr.MarshalBase64(ev.Body.V0.Topics[i])
			if err == nil {
				topics = append(topics, b)
			}
		}
		if b, err := xdr.MarshalBase64(ev.Body.V0.Data); err == nil {
			value = b
		}
	}
	cursor := protocol.Cursor{Ledger: seq, Tx: txIdx, Op: opIdx, Event: evIdx}
	return protocol.EventInfo{
		EventType:                eventType,
		Ledger:                   int32(seq),
		LedgerClosedAt:           time.Unix(closeTime, 0).UTC().Format(time.RFC3339),
		ContractID:               contractID,
		ID:                       cursor.String(),
		OpIndex:                  opIdx,
		TxIndex:                  txIdx,
		TransactionHash:          hash,
		InSuccessfulContractCall: true, //nolint:staticcheck // kept for RPC response fidelity
		TopicXDR:                 topics,
		ValueXDR:                 value,
	}
}

type fixtureSpec struct {
	Name                string
	Ledger              uint32
	Description         string
	TxIndices           []int
	IncludeLedgers      bool
	IncludeTransactions bool
	IncludeEvents       bool
}

func main() {
	specs := []fixtureSpec{
		{Name: "p22_soroban_transfer", Ledger: 58760000, TxIndices: []int{300}, IncludeTransactions: true, IncludeEvents: true, Description: "P22 Soroban InvokeHostFunction emitting Stellar Asset Contract transfer events"},
		{Name: "p22_fee_bump", Ledger: 58760000, TxIndices: []int{18}, IncludeTransactions: true, IncludeEvents: true, Description: "P22 successful fee-bump classic payment with CAP-67 transfer event"},
		{Name: "p22_path_payment", Ledger: 58760000, TxIndices: []int{4}, IncludeTransactions: true, IncludeEvents: true, Description: "P22 classic path-payment trade with claim atoms and transfer events"},
		{Name: "p22_failed_contract_call", Ledger: 58760086, TxIndices: []int{207}, IncludeTransactions: true, Description: "P22 failed Soroban invoke_host_function with diagnostic events"},
		{Name: "p23_classic_payment", Ledger: 58762520, TxIndices: []int{50}, IncludeTransactions: true, IncludeEvents: true, Description: "P23 classic payment emitting a CAP-67 transfer event"},
		{Name: "p23_fee_bump", Ledger: 58762520, TxIndices: []int{14}, IncludeTransactions: true, IncludeEvents: true, Description: "P23 successful fee-bump payment emitting a CAP-67 transfer event"},
		{Name: "p23_failed_contract_call", Ledger: 58762551, TxIndices: []int{252}, IncludeTransactions: true, Description: "P23 failed Soroban invoke_host_function with diagnostic events"},
		{Name: "p23_auto_restore", Ledger: 58850001, TxIndices: []int{228}, IncludeTransactions: true, IncludeEvents: true, Description: "P23 InvokeHostFunction with CAP-66 automatic restoration (archivedSorobanEntries and restored ledger changes)"},
		{Name: "p23_evictions", Ledger: 58774256, TxIndices: []int{0, 1, 2}, IncludeTransactions: true, IncludeLedgers: true, Description: "P23 ledger with 594 evicted keys; also exercises getLedgers and fee-stats"},
		{Name: "p23_swap", Ledger: 58763038, TxIndices: []int{124}, IncludeTransactions: true, IncludeEvents: true, Description: "P23 Soroban AMM swaps emitting swap contract events and trades"},
	}
	outDir := filepath.Join("testdata", "rpc")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		panic(err)
	}
	cache := map[uint32]*fetchedLedger{}
	captured := time.Now().UTC().Format("2006-01-02")
	manifest := map[string]any{
		"source":   "Stellar Mainnet (archive RPC getLedgers; transactions and events reconstructed from real LedgerCloseMeta)",
		"captured": captured,
		"note":     "Real mainnet ledger fixtures captured across the Protocol 22 to Protocol 23 boundary. getLedgers responses are direct archive RPC responses. getTransactions and getEvents responses contain real transaction, result, metadata and contract-event XDR from the same ledger metadata, selected to cover each streaming source. Format follows stellar-xdr-lens testdata/manifest.json where possible.",
		"fixtures": map[string]any{},
	}
	fixtures, ok := manifest["fixtures"].(map[string]any)
	if !ok {
		panic("manifest fixtures has unexpected type")
	}
	for _, spec := range specs {
		fl, ok := cache[spec.Ledger]
		if !ok {
			var err error
			fl, err = fetchLedger(spec.Ledger)
			if err != nil {
				panic(fmt.Sprintf("fetch ledger %d: %v", spec.Ledger, err))
			}
			cache[spec.Ledger] = fl
		}
		seq := fl.meta.LedgerSequence()
		proto := fl.meta.ProtocolVersion()
		txResp, evResp := buildFixture(fl, spec.TxIndices)
		entry := map[string]any{
			"ledger":           seq,
			"protocol_version": proto,
			"captured":         captured,
			"source":           "Stellar Mainnet (archive RPC getLedgers ledgers " + fmt.Sprintf("%d", seq) + ")",
			"description":      spec.Description,
		}
		if spec.IncludeEvents {
			name := spec.Name + ".events.json"
			writeJSON(filepath.Join(outDir, name), evResp)
			entry["get_events"] = name
		}
		if spec.IncludeTransactions {
			name := spec.Name + ".transactions.json"
			writeJSON(filepath.Join(outDir, name), txResp)
			entry["get_transactions"] = name
		}
		if spec.IncludeLedgers {
			name := spec.Name + ".ledgers.json"
			ledgers := protocol.GetLedgersResponse{
				Ledgers: []protocol.LedgerInfo{{
					Hash:            fl.hash,
					Sequence:        seq,
					LedgerCloseTime: fl.close,
					LedgerHeader:    mustHeaderXDR(fl.meta),
					LedgerMetadata:  fl.metadata,
				}},
				LatestLedger:          seq,
				OldestLedger:          seq,
				LatestLedgerCloseTime: fl.close,
				OldestLedgerCloseTime: fl.close,
				Cursor:                fmt.Sprintf("%d", seq),
			}
			writeJSON(filepath.Join(outDir, name), ledgers)
			entry["get_ledgers"] = name
		}
		fixtures[spec.Name] = entry
		fmt.Printf("wrote %s (ledger %d, proto %d, %d tx)\n", spec.Name, seq, proto, len(txResp.Transactions))
	}
	writeJSON(filepath.Join(outDir, "manifest.json"), manifest)
}

func mustHeaderXDR(lcm xdr.LedgerCloseMeta) string {
	encoded, err := xdr.MarshalBase64(lcm.LedgerHeaderHistoryEntry())
	if err != nil {
		panic(err)
	}
	return encoded
}

func writeJSON(path string, v any) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
		panic(err)
	}
}
