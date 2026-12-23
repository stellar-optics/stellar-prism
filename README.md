# DEX Trades and AMM Swaps

`prism trades` streams exchange activity from Stellar and normalizes each
record it recognizes into a **trade record**. It reads two sources today:

| Source | Where it comes from | Amount units |
|---|---|---|
| Classic path payments | `PathPaymentStrictSend` and `PathPaymentStrictReceive` results in `getTransactions` | Decimal (7 dp) |
| Soroban swaps | Contract events whose topics start with `swap` or `swapped`, followed by trader, input asset and output asset | **Raw token units** |

Classic order-book operations (`ManageSellOffer`, `ManageBuyOffer`,
`CreatePassiveSellOffer`) and liquidity-pool claim atoms are **not** emitted as
separate trade records. Path-payment results include claimed offers and pool
atoms in the operation's aggregate amounts; reserve-delta validation and a
pool ID field are not implemented yet.

```bash
prism trades --pair XLM/USDC --follow
prism trades --asset-pair XLM/USDC --follow   # alias for --pair
```

---

## 1. Trade record structure

Each detected trade produces one record. Human output prints one line per
trade; `--json` emits newline-delimited JSON (NDJSON), one object per line.

### Fields

`--json` wraps the trade payload with the common record header (`kind`, `id`,
`ledger`, `time`). The payload fields are:

| JSON key | Type | Description |
|---|---|---|
| `ledger` | number | Ledger sequence the trade closed in |
| `tx` | string | Hash of the transaction that produced the trade |
| `protocol` | string | `classic` for path payments, `soroban` for swap events |
| `operation` | string | `path_payment_strict_send`, `path_payment_strict_receive`, or `swap` |
| `trader` | string \| omitted | Operation source account, or the trader address in a Soroban event |
| `maker` | string \| omitted | First order-book seller claim atom, when present |
| `taker` | string \| omitted | Account that submitted the operation |
| `assetIn` | string \| omitted | Input asset, as `CODE:ISSUER`, `XLM`, or a contract address |
| `amountIn` | string \| omitted | Input amount (`7 dp` for classic, raw token units for Soroban) |
| `amountUnit` | string \| omitted | `raw token units` for Soroban records |
| `assetOut` | string \| omitted | Output asset |
| `amountOut` | string \| omitted | Output amount |
| `price` | string \| omitted | `amountOut / amountIn`, formatted to 8 decimal places |
| `opIndex` | number | Operation index, or the event index for Soroban swaps |

Amounts are strings so 7-decimal precision and large raw `i128` values survive
`jq`.

### Human output

```text
2026-12-17T00:00:00Z  ledger 51234567  classic path_payment_strict_send  2.0000000 XLM -> 1.9500000 XLM  price 0.97500000  trader G...
```

### JSON (NDJSON)

```bash
prism trades --pair XLM/USDC --json
```

```json
{"kind":"trade","id":"00051234567-000002-000000","ledger":51234567,"time":"2026-12-17T00:00:00Z","protocol":"classic","tx":"a1b2...","trader":"G...","taker":"G...","operation":"path_payment_strict_send","assetIn":"XLM","amountIn":"2.0000000","assetOut":"XLM","amountOut":"1.9500000","price":"0.97500000","opIndex":0}
```

---

## 2. Filtering by asset pair

Restrict the stream to a single market:

```bash
prism trades --pair XLM/USDC:GA5ZSEJYB37JRC5AVCIA5MOP4RHTM335X2KGX3IHOJAPP5RE34K4KZVN --follow
```

Pair syntax:

- `XLM` or `native` is the native lumen.
- `CODE:ISSUER` is a credit asset. Include the issuer: many accounts issue
  tokens called `USDC`.
- A bare code (`XLM/USDC`) matches any issuer of that code. Results can
  therefore include look-alike assets; use `CODE:ISSUER` for an exact market.
- The match ignores direction: `XLM/USDC` matches trades in both directions.

There is no pool-ID filter (`--pool`) yet; see the roadmap below.

---

## 3. How trades are detected

### 3.1 Classic path payments

`PathPaymentStrictSendResult.Success.Offers` and
`PathPaymentStrictReceiveResult.Success.Offers` carry claim atoms
(`ClaimAtomTypeOrderBook`, legacy `ClaimAtomTypeV0`, or
`ClaimAtomTypeLiquidityPool`). `prism` emits one trade record per successful
path-payment operation:

- `assetIn` / `amountIn` come from the operation's send asset/amount (strict
  receive sums the claim atoms' sold amounts).
- `assetOut` / `amountOut` come from the executed result.
- `maker` is the first order-book seller claim atom, when one is present.
- `price` is `amountOut / amountIn` rounded to 8 decimals.

A path payment can cross several markets internally, but prism currently
aggregates it into one record per operation, not one per hop.

### 3.2 Soroban swap events

Soroban AMMs do not produce claim atoms. `prism` recognizes contract events
whose topics are:

```text
["swap" | "swapped", <trader address>, <input asset address>, <output asset address>]
```

and whose data is a two-element vector holding the input and output amounts.
They become records with `protocol: "soroban"`, `trader` = trader,
`assetIn` = input asset, `assetOut` = output asset. The emitting contract ID is
not copied into the trade payload today.

**Amounts stay in raw token units.** `prism` does not look up each contract's
`decimals()`, so a 7-decimal SAC token shows `1000000000` for 100 units. Scale
them yourself (see the recipes below).

---

## 4. jq recipes

Only Soroban trades:

```bash
prism trades --json | jq -c 'select(.protocol=="soroban")'
```

Decimal price from the string price:

```bash
prism trades --pair XLM/USDC --json | jq -r '"\(.ledger) \(.price)"'
```

Scale a 7-decimal Soroban token's raw amounts:

```bash
prism trades --json | jq -c 'select(.protocol=="soroban")
  | .amountIn = ((.amountIn|tonumber) / 1e7) | .amountOut = ((.amountOut|tonumber) / 1e7)'
```

Large trades only (more than 10,000 XLM sent):

```bash
prism trades --pair XLM/USDC --json --follow | jq -c 'select(.assetIn=="XLM" and (.amountIn|tonumber) > 10000)'
```

---

## 5. Roadmap

- Emit one trade record per order-book or liquidity-pool claim atom, with
  seller/pool fields and a `liquidity_pool_id`.
- Reserve-delta validation for liquidity-pool claim atoms.
- Pool-ID filter (`--pool`).
- Decimal scaling for Soroban amounts via each token contract's `decimals()`.
- OHLC / candle aggregation.

See [docs/roadmap.md](docs/roadmap.md) for the project-wide roadmap.

---

## 6. Documentation

- [Protocol Compatibility Guide (Protocol 23+, meta versions and IDs)](docs/reference/protocol_compatibility.md)
- [CLI Command Reference](docs/cli/command_reference.md)
- [Configuration Options](docs/cli/config_options.md)
- [Architecture Overview](docs/architecture.md)
- [Event Deduplication Internals](docs/architecture/deduplication_internals.md)
- [Fee Stats Streaming Guide](docs/guides/fee_stats_streaming.md)
- [RPC Pooling and Failover Guide](docs/guides/rpc_pooling_and_failover.md)
- [Real-time Web Streaming (SSE and WebSocket)](docs/tutorials/web_streaming_sse_websocket.md)
- [API Descriptions (AsyncAPI for SSE/WebSocket, OpenAPI for HTTP)](docs/api/README.md)
- [Parquet and Cloud Object Storage Sinks](docs/sinks/parquet_and_cloud_storage.md)
- [Exec Sink: Piping Records to an External Command](docs/sinks/exec.md)
- [Dead Letter Queue Operations](docs/operations/dead_letter_queue.md)
- [State Inspection and Recovery Runbook (`prism state`)](docs/operations/state_recovery.md)
- [Kubernetes Deployment and High-Availability Leader Election](docs/operations/kubernetes_and_ha.md)
- [Troubleshooting Streaming Gaps and RPC Lag](docs/troubleshooting/streaming_gaps_and_lag.md)
- [Performance Tuning and Profiling](docs/performance/tuning_and_profiling.md)
- [KMS and State File Encryption](docs/security/kms_and_state_encryption.md)
- [Authoring Custom Sinks](docs/contributing/authoring_custom_sinks.md)
- [Streaming and Indexing Glossary](docs/reference/glossary.md)

---

## 7. Release Artifacts and Verification

Tagged releases (`v*`) publish prebuilt static binaries (`linux/amd64`, `linux/arm64`, `darwin/amd64`, `darwin/arm64`, `windows/amd64`), SHA-256 checksums (`checksums.txt`), per-archive SPDX SBOMs (`*.spdx.json`), keyless Cosign signatures (`checksums.txt.sigstore.json`), and multi-arch distroless OCI images (`ghcr.io/stellar-optics/prism`).

### Verify checksums with Cosign

```bash
cosign verify-blob \
  --bundle checksums.txt.sigstore.json \
  --certificate-identity-regexp '^https://github\.com/stellar-optics/stellar-prism/\.github/workflows/release\.yml@refs/tags/v.*$' \
  --certificate-oidc-issuer 'https://token.actions.githubusercontent.com' \
  checksums.txt

sha256sum --ignore-missing -c checksums.txt
```

### Run the container image

```bash
docker run --rm ghcr.io/stellar-optics/prism:latest version
```
