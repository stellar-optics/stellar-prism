package fakerpc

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
	"testing"
	"time"

	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/xdr"
)

const syncMainnetPassphrase = "Public Global Stellar Network ; September 2015"

// TestSyncRPCCorpus re-fetches every fixture ledger from the public archive RPC
// and verifies that the stored ledger metadata, envelopes, results and result
// metadata match the chain. It is opt-in because it uses the network:
//
//	PRISM_SYNC_CORPUS=1 go test ./internal/fakerpc -run TestSyncRPCCorpus
//
// Set PRISM_ARCHIVE_RPC_URL to use a different archive RPC endpoint.
func TestSyncRPCCorpus(t *testing.T) {
	if os.Getenv("PRISM_SYNC_CORPUS") != "1" {
		t.Skip("set PRISM_SYNC_CORPUS=1 to re-fetch corpus fixtures from the archive RPC")
	}
	rpcURL := os.Getenv("PRISM_ARCHIVE_RPC_URL")
	if rpcURL == "" {
		rpcURL = "https://soroban-rpc.mainnet.stellar.gateway.fm"
	}
	corpusDir := filepath.Join("..", "..", "testdata", "rpc")
	corpus, err := LoadCorpus(corpusDir)
	if err != nil {
		t.Fatalf("LoadCorpus() error = %v", err)
	}

	ledgerSet := map[uint32]bool{}
	for _, ledger := range corpus.Ledgers {
		ledgerSet[ledger.Sequence] = true
	}
	for _, tx := range corpus.Transactions {
		ledgerSet[tx.Ledger] = true
	}
	ledgers := make([]uint32, 0, len(ledgerSet))
	for seq := range ledgerSet {
		ledgers = append(ledgers, seq)
	}
	sort.Slice(ledgers, func(i, j int) bool { return ledgers[i] < ledgers[j] })

	storedLedgers := map[uint32]string{}
	for _, ledger := range corpus.Ledgers {
		storedLedgers[ledger.Sequence] = ledger.LedgerMetadata
	}
	txsByLedger := map[uint32][]int{}
	for i, tx := range corpus.Transactions {
		txsByLedger[tx.Ledger] = append(txsByLedger[tx.Ledger], i)
	}

	client := &http.Client{Timeout: 120 * time.Second}
	for _, seq := range ledgers {
		t.Run(fmt.Sprintf("ledger_%d", seq), func(t *testing.T) {
			raw, closeTime, err := fetchSyncLedger(client, rpcURL, seq)
			if err != nil {
				t.Fatalf("fetching ledger %d: %v", seq, err)
			}
			if metadata, ok := storedLedgers[seq]; ok {
				if metadata != raw {
					t.Errorf("stored getLedgers metadataXdr for ledger %d differs from archive RPC", seq)
				}
			}
			metadata, err := base64.StdEncoding.DecodeString(raw)
			if err != nil {
				t.Fatalf("decoding metadataXdr: %v", err)
			}
			var lcm xdr.LedgerCloseMeta
			if err := lcm.UnmarshalBinary(metadata); err != nil {
				t.Fatalf("unmarshalling LedgerCloseMeta: %v", err)
			}
			if lcm.LedgerSequence() != seq {
				t.Fatalf("archive RPC returned ledger %d, want %d", lcm.LedgerSequence(), seq)
			}
			if lcm.LedgerCloseTime() != closeTime {
				t.Errorf("ledger close time = %d, want %d", lcm.LedgerCloseTime(), closeTime)
			}

			envByHash := map[string]xdr.TransactionEnvelope{}
			for _, env := range lcm.TransactionEnvelopes() {
				hash, err := network.HashTransactionInEnvelope(env, syncMainnetPassphrase)
				if err == nil {
					envByHash[hex.EncodeToString(hash[:])] = env
				}
			}
			idxByHash := map[string]int{}
			for i := 0; i < lcm.CountTransactions(); i++ {
				pair := lcm.TransactionResultPair(i)
				idxByHash[hex.EncodeToString(pair.TransactionHash[:])] = i
			}

			for _, idx := range txsByLedger[seq] {
				tx := corpus.Transactions[idx]
				env, ok := envByHash[tx.TransactionHash]
				if !ok {
					t.Errorf("transaction %s not found in archive ledger %d", tx.TransactionHash, seq)
					continue
				}
				envXDR, err := xdr.MarshalBase64(env)
				if err != nil {
					t.Fatalf("marshalling envelope: %v", err)
				}
				if envXDR != tx.EnvelopeXDR {
					t.Errorf("transaction %s envelopeXdr differs from archive RPC", tx.TransactionHash)
				}
				txIdx, ok := idxByHash[tx.TransactionHash]
				if !ok {
					t.Errorf("transaction %s result not found in archive ledger %d", tx.TransactionHash, seq)
					continue
				}
				pair := lcm.TransactionResultPair(txIdx)
				resultXDR, err := xdr.MarshalBase64(pair.Result)
				if err != nil {
					t.Fatalf("marshalling result: %v", err)
				}
				if resultXDR != tx.ResultXDR {
					t.Errorf("transaction %s resultXdr differs from archive RPC", tx.TransactionHash)
				}
				meta := lcm.TxApplyProcessing(txIdx)
				metaXDR, err := xdr.MarshalBase64(meta)
				if err != nil {
					t.Fatalf("marshalling result meta: %v", err)
				}
				if metaXDR != tx.ResultMetaXDR {
					t.Errorf("transaction %s resultMetaXdr differs from archive RPC", tx.TransactionHash)
				}
			}
		})
	}
}

type syncLedgerResponse struct {
	Result struct {
		Ledgers []struct {
			Sequence        uint32 `json:"sequence"`
			LedgerCloseTime int64  `json:"ledgerCloseTime,string"`
			MetadataXdr     string `json:"metadataXdr"`
		} `json:"ledgers"`
	} `json:"result"`
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func fetchSyncLedger(client *http.Client, rpcURL string, seq uint32) (string, int64, error) {
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "getLedgers",
		"params": map[string]any{
			"startLedger": seq,
			"pagination":  map[string]any{"limit": 1},
		},
	})
	if err != nil {
		return "", 0, err
	}
	resp, err := client.Post(rpcURL, "application/json", bytes.NewReader(body))
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", 0, err
	}
	if resp.StatusCode != http.StatusOK {
		return "", 0, fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(raw))
	}
	var out syncLedgerResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", 0, err
	}
	if out.Error != nil {
		return "", 0, fmt.Errorf("RPC error %d: %s", out.Error.Code, out.Error.Message)
	}
	if len(out.Result.Ledgers) == 0 {
		return "", 0, fmt.Errorf("ledger %d not returned", seq)
	}
	return out.Result.Ledgers[0].MetadataXdr, out.Result.Ledgers[0].LedgerCloseTime, nil
}
