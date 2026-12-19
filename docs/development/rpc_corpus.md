# RPC golden corpus

`testdata/rpc/` holds real Stellar Mainnet responses used by the offline golden
tests in `internal/cli/corpus_golden_test.go`. Its `manifest.json` follows the
same shape as `testdata/manifest.json` (`source`, `captured`, `note`,
`fixtures`).

## What is captured

Fixtures span the Protocol 22 → Protocol 23 boundary:

| Fixture | Ledger | Protocol | Covers |
| --- | ---: | ---: | --- |
| `p22_soroban_transfer` | 58760000 | 22 | Soroban SAC `transfer` events |
| `p22_fee_bump` | 58760000 | 22 | successful fee-bump payment |
| `p22_path_payment` | 58760000 | 22 | classic path payment and trade |
| `p22_failed_contract_call` | 58760086 | 22 | failed contract call and diagnostic events |
| `p23_classic_payment` | 58762520 | 23 | classic CAP-67 payment event |
| `p23_fee_bump` | 58762520 | 23 | P23 fee-bump payment event |
| `p23_failed_contract_call` | 58762551 | 23 | P23 failed contract call with diagnostics |
| `p23_auto_restore` | 58850001 | 23 | CAP-66 auto-restore and restored ledger changes |
| `p23_evictions` | 58774256 | 23 | eviction ledger (594 evicted keys), `getLedgers`, fee stats |
| `p23_swap` | 58763038 | 23 | P23 Soroban swap contract events |

All P23 fixtures use `TransactionMetaV4`; the eviction fixture stores the full
real `metadataXdr` returned by `getLedgers`.

### Provenance

The public archive RPCs only serve historical `getLedgers`; they do not serve
historical `getEvents` or `getTransactions` beyond the recent window. The
`getLedgers` response (`p23_evictions.ledgers.json`) is a direct archive RPC
response. The `getEvents` and `getTransactions` files contain real transaction,
result, metadata and contract-event XDR selected from the same real mainnet
ledger metadata fetched through `getLedgers`. They are stored in the same JSON
shape that the RPC returns, so `internal/fakerpc` serves them unchanged.

## Recapture

Run from the repository root:

```sh
# Re-fetch every fixture ledger from the public archive RPC and rewrite the
# manifest and response files. Needs network access.
go run ./internal/tools/capturecorpus
```

Then verify the new responses still match the archive RPC and refresh the
golden NDJSON files:

```sh
PRISM_SYNC_CORPUS=1 go test ./internal/fakerpc -run TestSyncRPCCorpus -count=1
PRISM_UPDATE_GOLDEN=1 go test ./internal/cli -run TestRPCCorpusGolden -count=1
go test ./internal/cli -run TestRPCCorpusGolden -count=1
```

`TestSyncRPCCorpus` is skipped unless `PRISM_SYNC_CORPUS=1`. Set
`PRISM_ARCHIVE_RPC_URL` to use another archive RPC endpoint.

## Golden tests

`TestRPCCorpusGolden` loads this corpus through `fakerpc.LoadCorpus` and
`fakerpc.NewCorpusServer`, then pins the NDJSON output of `events`,
`transactions`, `storage`, `trades`, `fee-stats` and `ledgers` in `golden/`.
It runs offline with the rest of `go test ./...`.
