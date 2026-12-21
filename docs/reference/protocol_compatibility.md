# Protocol compatibility

This guide maps what `prism` can decode to the Stellar protocol and transaction
metadata versions that produce it. It covers Protocol 23 (CAP-67 unified
events, `TransactionMeta` V4, `LedgerCloseMeta` V2) and the boundary on either
side of an upgrade, so output can be compared with Horizon or Hubble without
guessing which XDR arm a record came from.

The guide is descriptive, not aspirational: every capability below names the
test or fixture that proves it. XDR decoding is bounded by the pinned
`github.com/stellar/go-stellar-sdk v0.7.3` (`go.mod`). That SDK defines:

- `TransactionMeta` arms V0, V1, V2, V3 and V4;
- `LedgerCloseMeta` arms V0, V1 and V2;
- `TransactionEventStage`: `BeforeAllTxs` (0), `AfterTx` (1) and `AfterAllTxs` (2);
- `SorobanTransactionMeta` (V3) and `SorobanTransactionMetaV2` (V4).

A meta arm newer than those cannot be decoded at all; see
[Unknown future meta versions](#unknown-future-meta-versions).

## Feature matrix

`V3` / `LCM V1` are the arms used before Protocol 23 for Soroban activity.
`V4` / `LCM V2` are the arms Protocol 23 can produce. Classic-only ledgers
before Protocol 20 carry no Soroban events, so only the storage, fee stats,
trades and ledger rows below apply to them.

| Protocol / meta arm | Data path | Events | Storage changes | Fee stats | Trades | Ledgers summary |
|---|---|---|---|---|---|---|
| Classic (V0–V2 meta, no Soroban) | `getTransactions` | none | created/updated/removed from V0–V2 change groups | base fee/reserve and inclusion fees | path-payment records only when a result contains path-payment ops | not from `getTransactions` |
| Protocol 20–22 (V3 meta, LCM V1) | `getEvents` | RPC events as returned; SAC shapes decoded | n/a (RPC events only) | n/a | n/a | n/a |
| Protocol 20–22 (V3 meta, LCM V1) | `getTransactions` | `V3.SorobanMeta.Events` via LCM extraction; `getEvents` returns the same RPC events | V3 before/operation/after groups | Soroban resource fee from `V3.SorobanMeta.Ext` | path payments from result XDR + Soroban `swap` events from `V3.SorobanMeta.Events` | n/a |
| Protocol 20–22 (V3 meta, LCM V1) | `getLedgers` / `replay` | LCM extraction reads the V3 events; `replay` itself emits only ledger records | only through `--storage`/`storage` source, not `replay` | `fee-stats` reads `getLedgers` + `getTransactions` | n/a | `LedgerInfo` or LCM V0/V1 decoded; ID `%010d` |
| Protocol 23+ (V4 meta, LCM V2) | `getEvents` | RPC events, including CAP-67 classic-operation SAC events when RPC publishes them | n/a | n/a | n/a | n/a |
| Protocol 23+ (V4 meta, LCM V2) | `getTransactions` | `V4.Events` flattened across all `TransactionEventStage` values | V4 `TxChangesBefore`, `Operations`, `TxChangesAfter`; `restored` change type kept | Soroban resource fee from `V4.SorobanMeta.Ext`; post-tx fee processing is not read | path payments + Soroban `swap` events from `V4.Events` | n/a |
| Protocol 23+ (V4 meta, LCM V2) | `getLedgers` / `replay` | LCM extraction reads V4 events across stages; `replay` emits ledger records only | only through `storage` | same as above | n/a | LCM V2 decoded; `TransactionResultMetaV1.PostTxApplyFeeProcessing` ignored; ID `%010d` |
| Unknown future arm (e.g. `TransactionMeta` V5, `LedgerCloseMeta` V3) | any decoding path | not decoded; see below | `--skip-unknown-meta` skips the transaction in `storage` | silently contributes zero resource fee | classic path payments still decode; Soroban meta events are skipped | `replay` fails with an XDR decode error |

### What "meta arm" means per path

- **`getEvents`** (`prism events`, `prism aggregate`,
  `pkg/stream/events.go` `EventSource`) never decodes `TransactionMeta` or
  `LedgerCloseMeta`. It consumes the RPC's `EventInfo` list and keeps the
  server event ID. SAC decoding accepts both legacy and map payloads
  (`TestDecodeSACEventShapes`, `TestEventRecordDecodesSACAndKeepsRawXDR` in
  `pkg/stream/events_test.go`). Because the filter is server-side, a classic
  operation's CAP-67 SAC event appears here only if the RPC returns it.
- **`getTransactions`** (`prism transactions`, `operations`, `storage`,
  `trades`, `wasm`, `contracts`; `prism fee-stats` also calls it) decodes
  `TransactionResultMetaXDR` as `xdr.TransactionMeta`:
  - Events live in `V3.SorobanMeta.Events` for V3 and `V4.Events` for V4. `V4`
    stores each event as a `TransactionEvent` with a stage; prism flattens all
    stages into `Record.Event` and does **not** expose the stage. Proof:
    `TestProtocolCompatEventsFromMetaV3AndV4` and
    `TestProtocolCompatSorobanEventsFromMetaV3AndV4`.
  - Storage changes are extracted from V0–V4 change groups by
    `pkg/stream/storage_changes.go`; the `LedgerEntryChangeTypeLedgerEntryRestored`
    arm becomes `changeType: "restored"`, so auto-restore of archived entries
    is visible without a special flag. Proof:
    `TestStorageChangeSourceExtractsContractEntries` (includes a restored TTL
    change) and `TestStorageChangeSourceSupportsAllMetaVersions` (V0–V4) in
    `pkg/stream/storage_changes_test.go`.
  - Fee stats read the header from `getLedgers`, inclusion fees from
    `TransactionResultXDR`, and the Soroban resource fee from `V3.SorobanMeta.Ext`
    or `V4.SorobanMeta.Ext`. `TransactionResultMetaV1.PostTxApplyFeeProcessing`
    (present in LCM V2) is not read by prism. Proof:
    `TestProtocolCompatFeeStatsResourceFeeMetaVersions` in
    `pkg/stream/protocol_internal_test.go`.
  - Trades read classic path-payment claim atoms from the result XDR
    (`PathPaymentStrictSend` / `PathPaymentStrictReceive`). They read Soroban
    swap events from the same V3/V4 event list. Standalone classic order-book
    offer operations are not normalized into trade records by the current
    implementation. Proof:
    `TestExtractPathPaymentTradeUsesExecutedAmounts`,
    `TestSorobanSwapEventIsNormalized` in `pkg/stream/trades_test.go`, and
    `TestProtocolCompatSorobanEventsFromMetaV3AndV4`.
- **`getLedgers` / LCM**:
  - `prism ledgers` streams RPC `LedgerInfo` and stores the base64 ledger
    metadata in `Record.Close.MetadataXDR`; it does not decode the LCM itself.
  - `prism replay` decodes `xdr.LedgerCloseMeta` V0, V1 and V2 from history
    archive checkpoints and emits one ledger summary per sequence. Proof:
    `createSampleLedgerCloseMeta` (LCM V0) and `TestReplayCommandOfflineIntegration`
    in `internal/cli/replay_test.go`; `TestProtocolCompatReplayLCMV2` covers the
    V2 arm.
  - `ExtractEventsFromLedgerCloseMeta` / `...Standard` / `...Pooled`
    accept an LCM V0/V1/V2 and walk `TxApplyProcessing`, which handles V3 and
    V4 meta as above. Proof: `TestExtractEventsEquivalence` in
    `pkg/stream/events_bench_test.go` and
    `TestProtocolCompatEventsFromMetaV3AndV4`.

## Record ID formats and ordering

Every source produces a fixed-width, zero-padded ID so that lexicographic
order equals chronological order. The tailer relies on that property for
de-duplication (`docs/architecture.md`, "IDs are fixed-width and zero-padded").
IDs are **not** interchangeable between paths; compare records by ledger,
transaction hash and indices when crossing sources.

| Source / path | Format | Fields | Ordering and notes | Evidence |
|---|---|---|---|---|
| `getEvents` (`events`, `aggregate`) | `%019d-%010d` | RPC cursor: TOID (`ledger`, `tx`, `op`) then event index | Server-defined; monotonic by ledger, transaction, operation, event | `protocol.Cursor.String()` in `protocols/rpc/cursor.go`; `TestEventIndexMatchesCursorParsing` |
| LCM event extraction (`ExtractEventsFromLedgerCloseMeta*`) | `%010d-%06d-%06d` | ledger, transaction index in processing order, event index within the transaction | Monotonic; event index spans the flattened V4 stage list | `TestProtocolCompatEventsFromMetaV3AndV4`, `TestExtractEventsEquivalence` |
| `getTransactions` | `%010d-%07d` | ledger, application order | Monotonic; seven digits hold a full ledger's order field | `pkg/stream/transactions.go`; `TestTransactionRecordMapping` and `TestTransactionIDsFixedWidthAcrossPages` in `pkg/stream/transactions_test.go` |
| `ledgers` / `ledger-meta` / `fee-stats` | `%010d` | ledger sequence | One record per ledger | `TestProtocolCompatLedgerSummaryIDs`, `TestLedgerMetaSourceBasics` |
| `replay` (LCM) | `%010d` | ledger sequence | Same shape as `ledgers` | `TestReplayCommandOfflineIntegration`, `TestProtocolCompatReplayLCMV2` |
| `storage` | `%010d-%06d-%06d` | ledger, transaction application order, change index in that transaction | Monotonic within a transaction; change index restarts per transaction | `TestStorageChangeSourcePaginatesAndPreservesCursor`, `TestStorageChangeSourceExtractsContractEntries` |
| `trades` | `%010d-%06d-%06d` | ledger, transaction index, operation index (or `len(ops)+event index` for Soroban events) | Monotonic per transaction; classic and Soroban events share the transaction sequence | `TestExtractPathPaymentTradeUsesExecutedAmounts`, `TestSorobanSwapEventIsNormalized` |

Consequences when comparing with Horizon or Hubble:

- RPC `getEvents` IDs are cursors (`0000000000017037362-0000000000` shape, 29
  characters) and never equal an LCM-derived `0000170373-000000-000000` ID
  even for the same event. Match on ledger, transaction hash and event index
  instead.
- `ledgers` and `replay` both use `%010d`, so the same ledger has the same ID
  from either path.
- Records are strictly increasing within one stream, but the numeric value of
  an ID from one source has no meaning in another source.

## Unknown future meta versions

The pinned SDK's XDR unions reject unknown switch values. For a
`TransactionMeta` with `V = 5`, `xdr.SafeUnmarshalBase64` fails with:

```text
union TransactionMeta has invalid V (int32) switch value '5'
```

What each command does with that error:

| Command | Behaviour | Skip flag |
|---|---|---|
| `prism storage` | Fails the fetch with `decoding result meta: ... union TransactionMeta has invalid V (int32) switch value '5'` (wrapped in `storage change source: transaction <hash>: ...`). With `--skip-unknown-meta`, the transaction is skipped and the stream continues. | `--skip-unknown-meta` |
| `prism trades` | Classic path-payment trades still come from the result XDR; the meta decode error is ignored, so only Soroban swap events from that transaction are absent. | none needed |
| `prism fee-stats` | The transaction's Soroban resource fee contributes `0`; inclusion fees still come from the result XDR. | none |
| `prism events` / `aggregate` | Not affected: the RPC decodes events before prism sees them. | n/a |
| `prism replay` | An unknown `LedgerCloseMeta` arm fails parsing with `unframed XDR unmarshal: ... union LedgerCloseMeta has invalid V (int32) switch value '3'`. | none |
| `prism ledgers` | Does not decode the metadata, so it still emits the ledger record. | n/a |

Proof: `TestProtocolCompatStorageUnknownMetaVersion` in
`pkg/stream/protocol_compatibility_test.go` covers the error text and the
`--skip-unknown-meta` skip; `TestProtocolCompatReplayUnknownLCM` in
`internal/cli/protocol_compatibility_test.go` covers the replay parse error.

## Related documents

- [Architecture overview](../architecture.md)
- [Storage change streaming](../guides/storage_change_streaming.md)
- [Fee stats streaming](../guides/fee_stats_streaming.md)
- [CLI command reference](../cli/command_reference.md)
