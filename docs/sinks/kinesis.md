# Amazon Kinesis Data Streams sink

`stellar-prism` can publish stream records directly to an Amazon Kinesis Data
Stream using `PutRecords` batching, SigV4 signing, and the shared AWS
credential chain.

- [Quick start](#quick-start)
- [CLI flags](#cli-flags)
- [Ordering by partition key](#ordering-by-partition-key)
- [Batching and partial failure retries](#batching-and-partial-failure-retries)
- [Credentials](#credentials)

---

## Quick start

```sh
prism events \
  --follow \
  --network mainnet \
  --contract CDLZF...CYSC \
  --sink-kinesis-stream stellar-events \
  --sink-region us-east-1
```

---

## CLI flags

| Flag | Default | Description |
|---|---|---|
| `--sink-kinesis-stream` | — | Kinesis stream name or ARN (enables the sink) |
| `--sink-kinesis-partition-by` | `contract` | PartitionKey strategy: `contract`, `tx`, or `record` |
| `--sink-kinesis-endpoint` | regional AWS endpoint | Override Kinesis endpoint URL (for LocalStack or VPC endpoints) |
| `--sink-kinesis-batch-size` | `500` | Records per `PutRecords` call (1–500) |
| `--sink-kinesis-flush-interval` | `250ms` | Flush a partial batch after this interval (`0` disables the timer) |
| `--sink-kinesis-max-retries` | `3` | Max retries for per-record partial failures |
| `--sink-region` | AWS SDK default | AWS signing region |

---

## Ordering by partition key

Kinesis guarantees strict FIFO ordering **within each shard**, and the shard
for a record is determined by hashing its `PartitionKey`. Choosing the right
`--sink-kinesis-partition-by` strategy controls ordering vs. shard spread:

- **`contract` (default):** Uses the event's `contract_id` as the
  `PartitionKey` (falling back to `tx_hash`, then record `id` for non-contract
  records). All events emitted by the same smart contract hash to the same
  shard and are delivered to consumers in ledger order.
- **`tx`:** Uses the transaction hash (`tx_hash`), keeping all events and the
  parent transaction ordered together on one shard.
- **`record`:** Uses the unique record `id`, distributing load evenly across
  all shards when per-contract ordering is not required.

Partition keys longer than 256 UTF-8 bytes are truncated to the Kinesis
maximum.

---

## Batching and partial failure retries

The sink buffers records up to `--sink-kinesis-batch-size` (maximum `500`) or
`--sink-kinesis-flush-interval`, and enforces Kinesis's 5 MiB per-request
payload limit by splitting oversized batches automatically.

Because `PutRecords` can succeed partially (returning `200 OK` with
`FailedRecordCount > 0`), the sink inspects each response entry, extracts only
the failed records in their original order, and retries them with exponential
backoff up to `--sink-kinesis-max-retries`. Non-retryable
`ValidationException` errors fail immediately without retrying.

---

## Credentials

Kinesis uses the shared AWS credential loader (`internal/awssig`), supporting:

1. Static keys (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN`)
2. The AWS SDK default credential chain (IRSA / EKS web identity, EC2/ECS
   instance roles, AWS SSO, and shared `~/.aws/credentials`) with automatic
   token refresh.
