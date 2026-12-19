# DEX Trades and AMM Swaps

`prism trades` streams decentralized-exchange activity from the Stellar network and normalizes each executed path payment or Soroban swap into a **trade record**. It covers these sources:

| Source | Where it comes from | Amount units |
|---|---|---|
| Classic path payments | Claim atoms in `path_payment_strict_send` and `path_payment_strict_receive` results | Decimal strings (7 decimal places) |
| Classic AMM (liquidity pools) | `ClaimAtomTypeLiquidityPool` claim atoms inside a path-payment result | Decimal strings (7 decimal places) |
| Soroban swaps | Contract events whose topics are `swap` (or `swapped`), trader, input asset, output asset | **Raw token units** |

`prism` emits one trade record per path-payment operation and one per recognized Soroban swap event. Classic offer-book fills outside path payments are not normalized today; see the [roadmap](#5-roadmap).

```bash
prism trades --pair XLM/USDC --follow
```

The pair filter flag is `--pair`. `--asset-pair` is not registered.

---

## 1. Trade record structure

`--json` emits newline-delimited JSON (NDJSON), one object per line. Human output prints one line per trade using the same fields.

### Fields

| JSON key | Type | Description |
|---|---|---|
| `kind` | string | Always `trade` |
| `id` | string | Record ID in `<ledger>-<tx index>-<op index>` zero-padded form |
| `ledger` | number | Ledger sequence the trade closed in |
| `time` | string | Close time in UTC RFC 3339 format; omitted when unknown |
| `protocol` | string | `classic` or `soroban` |
| `tx` | string | Hash of the transaction that produced the trade |
| `trader` | string, optional | Account or contract address of the trader; omitted when unknown |
| `maker` | string, optional | Seller account of the first matching order-book claim atom; omitted when none |
| `taker` | string, optional | Operation source account (or transaction source); for Soroban swaps, the trader |
| `operation` | string | `path_payment_strict_send`, `path_payment_strict_receive`, or `swap` |
| `assetIn` | string, optional | Sold asset: `XLM`, `CODE:ISSUER`, or a contract/account address for Soroban swaps |
| `amountIn` | string, optional | Amount of `assetIn`, as a decimal string for classic trades and a raw integer string for Soroban swaps |
| `amountUnit` | string, optional | Present as `raw token units` on Soroban swap records |
| `assetOut` | string, optional | Bought asset |
| `amountOut` | string, optional | Amount of `assetOut` |
| `price` | string, optional | `amountOut / amountIn` formatted as a decimal string with 8 decimal places |
| `opIndex` | number | Operation index for classic trades; event index for Soroban swaps |

Amounts are strings so 7-decimal precision and large raw `i128` values survive `jq` without loss. `liquidity_pool_id` is **not** a field in the current output; see the [roadmap](#5-roadmap).

The exact NDJSON output is covered by the golden files
[`trade_path_payment.json`](pkg/sink/testdata/trade_path_payment.json) and
[`trade_soroban.json`](pkg/sink/testdata/trade_soroban.json), exercised by
`pkg/sink/trades_golden_test.go`.

### Human output

```text
2026-01-01T00:00:00Z  ledger 42  classic path_payment_strict_send  2.0000000 XLM -> 1.9500000 XLM  price 0.97500000  trader G...
2026-01-01T00:00:00Z  ledger 43  soroban swap  100 C... -> 250 C...  price 2.50000000  trader G...  (raw token units)
```

### JSON (NDJSON)

```bash
prism trades --pair XLM/USDC --json
```

```json
{"kind":"trade","id":"0000000042-000002-000000","ledger":42,"time":"2026-01-01T00:00:00Z","protocol":"classic","tx":"abc","trader":"G...","taker":"G...","operation":"path_payment_strict_send","assetIn":"XLM","amountIn":"2.0000000","assetOut":"XLM","amountOut":"1.9500000","price":"0.97500000","opIndex":0}
{"kind":"trade","id":"0000000043-000001-000000","ledger":43,"time":"2026-01-01T00:00:00Z","protocol":"soroban","tx":"tx","trader":"G...","taker":"G...","operation":"swap","assetIn":"C...","amountIn":"100","amountUnit":"raw token units","assetOut":"C...","amountOut":"250","price":"2.50000000","opIndex":0}
```

---

## 2. Filtering by asset pair

Restrict the stream to a single market:

```bash
prism trades --pair XLM/USDC:GA5ZSEJYB37JRC5AVCIA5MOP4RHTM335X2KGX3IHOJAPP5RE34K4KZVN --follow
```

Pair syntax and matching:

- `XLM` matches the native lumen. Use `XLM`; `native` is not an alias in the pair filter.
- `CODE:ISSUER` matches a credit asset exactly (case-insensitive).
- A bare credit code such as `USDC` matches **any issuer** whose asset code is `USDC`, because matching accepts a `CODE:` prefix. Results can therefore include look-alike assets; always include the issuer when you need one token.
- Matching ignores direction: `XLM/USDC` matches trades in both directions.
- Pool-ID filtering (`--pool`) is not implemented yet and is listed in the [roadmap](#5-roadmap).

---

## 3. How trades are detected

### 3.1 Classic path-payment trades

`prism` inspects the claim atoms returned by these operations:

- `PathPaymentStrictSendResult.Success.Offers`
- `PathPaymentStrictReceiveResult.Success.Offers`

For each successful path-payment operation it emits **one** record. `assetIn` and `assetOut` are the operation's send and destination assets. `amountIn` is the send amount for strict send, or the sum of the claim atoms' `AmountSold` for strict receive. `amountOut` is the final amount received. `seller`/`maker` is the first order-book claim atom's seller when there is one. `price` is `amountOut / amountIn`, formatted as a decimal string with 8 decimal places.

Classic `ManageSellOffer`, `ManageBuyOffer`, and `CreatePassiveSellOffer` fills are not normalized into trade records today. A multi-hop path payment still produces one record for the operation, not one per hop.

### 3.2 AMM liquidity-pool trades

A path payment can include `ClaimAtomTypeLiquidityPool` claim atoms. `prism` includes their `AmountSold` in the strict-receive `amountIn` total, but it does not currently emit a separate `liquidity_pool` source, set `liquidity_pool_id`, or set the pool ID as `seller`. It also does not cross-check pool reserve changes in ledger metadata or emit reserve fields. These are roadmap items.

### 3.3 Soroban swap events

Soroban AMMs don't produce claim atoms. `prism` recognizes contract events whose topics are:

```
["swap", <trader address>, <input asset>, <output asset>]
```

or the same shape with `"swapped"` as the event name. The event data must be a vector of two integers: input amount and output amount. The trader can be an account (`G...`) or contract (`C...`) address; the input and output assets are rendered as their address strings.

They become records with `protocol: "soroban"`, `operation: "swap"`, `trader` and `taker` set to the trader, `assetIn`/`amountIn` set to the input asset and amount, and `assetOut`/`amountOut` set to the output asset and amount. Contract event schemas are application-defined, so unrecognized layouts are ignored.

**Amounts stay in raw token units.** `prism` doesn't look up each contract's `decimals()`, so a 7-decimal SAC token shows `1000000000` for 100 units. Scale them yourself (see the recipes below). The emitting contract ID and a liquidity pool ID are not stored in the record.

---

## 4. jq recipes

Soroban swaps only:

```bash
prism trades --json | jq -c 'select(.protocol=="soroban")'
```

Decimal price from the string:

```bash
prism trades --pair XLM/USDC --json | jq -r '"\(.ledger) \(.price|tonumber)"'
```

Scale a 7-decimal Soroban token's raw amounts:

```bash
prism trades --json | jq -c 'select(.protocol=="soroban")
  | .amountIn = ((.amountIn|tonumber) / 1e7) | .amountOut = ((.amountOut|tonumber) / 1e7)'
```

Large trades only (more than 10,000 XLM sold):

```bash
prism trades --pair XLM/USDC --json --follow | jq -c 'select(.assetIn=="XLM" and (.amountIn|tonumber) > 10000)'
```

---

## 5. Roadmap

- Normalize liquidity-pool claim atoms into their own source with `liquidity_pool_id`
- Pool-ID filter (`--pool <id>`)
- Reserve-delta validation and reserve fields for AMM trades
- Offer-book fills from `ManageSellOffer`, `ManageBuyOffer`, and `CreatePassiveSellOffer`
- Per-hop trade records for multi-hop path payments
- Decimal scaling for Soroban amounts via each token contract's `decimals()`
- Recording the emitting contract ID for Soroban swaps
- OHLC / candle aggregation

Unimplemented items are also tracked in [docs/roadmap.md](docs/roadmap.md).

---

## 6. Documentation

- [CLI Command Reference](docs/cli/command_reference.md)
- [Configuration Options](docs/cli/config_options.md)
- [Architecture Overview](docs/architecture.md)
- [Event Deduplication Internals](docs/architecture/deduplication_internals.md)
- [Fee Stats Streaming Guide](docs/guides/fee_stats_streaming.md)
- [RPC Pooling and Failover Guide](docs/guides/rpc_pooling_and_failover.md)
- [Real-time Web Streaming (SSE and WebSocket)](docs/tutorials/web_streaming_sse_websocket.md)
- [Parquet and Cloud Object Storage Sinks](docs/sinks/parquet_and_cloud_storage.md)
- [Dead Letter Queue Operations](docs/operations/dead_letter_queue.md)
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
