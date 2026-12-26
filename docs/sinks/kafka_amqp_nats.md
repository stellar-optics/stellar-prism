# Kafka, AMQP and NATS sinks

This guide describes the broker sinks in `pkg/sink` and the metadata they
attach to each record.

- [Record metadata headers](#record-metadata-headers)
- [Kafka](#kafka)
- [AMQP](#amqp)
- [NATS and JetStream](#nats-and-jetstream)
- [Filtering and idempotency recipes](#filtering-and-idempotency-recipes)

---

## Record metadata headers

Kafka and AMQP attach the same metadata headers to every message, so consumers
can route, filter or de-duplicate without parsing the JSON body. Values are
plain ASCII or decimal strings (Kafka header values are bytes; AMQP values are
strings).

| Header | Value |
|---|---|
| `prism-record-id` | The record ID (`Record.ID`), unique and stable for de-duplication |
| `prism-kind` | Record kind: `event`, `transaction`, `ledger`, `operation`, `storage_change`, `wasm_deployment`, `trade`, `fee_stats`, `simulation` |
| `prism-ledger` | Ledger sequence as a decimal string |
| `prism-contract-id` | Contract ID when the record carries one (events, storage changes, WASM deployments); omitted otherwise |
| `prism-schema` | JSON record schema version (`1` in this release, `sink.RecordSchemaVersion`) |

Implementation: `recordMetadataHeaders` in
[`pkg/sink/record_json.go`](../../pkg/sink/record_json.go).

Kafka header emission is controlled by `--kafka-headers` (default `true`).
Pass `--kafka-headers=false` to publish messages with no headers. AMQP message
headers are always attached.

The existing NATS sink attaches JetStream's `Nats-Msg-Id` header (or the
equivalent publish option) for deduplication, and Pub/Sub sets `record_id` and
`kind` attributes.

---

## Kafka

```sh
prism events --contract CDLZF...CYSC --follow \
  --kafka-brokers kafka-1:9092,kafka-2:9092 \
  --kafka-topic soroban-events
```

| Flag | Default | Description |
|---|---|---|
| `--kafka-brokers` | — | comma-separated broker addresses; requires `--kafka-topic` |
| `--kafka-topic` | — | destination topic (must exist; prism never auto-creates it) |
| `--kafka-partition-by` | `contract` | message key: `contract`, `tx` or `record` |
| `--kafka-headers` | `true` | attach the `prism-*` metadata headers |
| `--sink-kafka-format` | `json` | message value encoding: `json`, `avro`, or `protobuf` |
| `--kafka-schema-registry-url` | — | Confluent-compatible Schema Registry URL (required for `avro` and `protobuf`) |
| `--kafka-schema-registry-user` | — | HTTP Basic auth username for Schema Registry |
| `--kafka-schema-registry-password` | `$PRISM_SCHEMA_REGISTRY_PASSWORD` | HTTP Basic auth password for Schema Registry |
| `--kafka-schema-registry-token` | `$PRISM_SCHEMA_REGISTRY_TOKEN` | Bearer token for Schema Registry |
| `--kafka-schema-registry-ca` | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-key` | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | `false` | skip TLS certificate verification for Schema Registry |

The sink uses kafka-go's synchronous `Writer` with `RequiredAcks=all` and the
hash balancer. Headers are set on `kafka.Message.Headers` and are preserved by
kafka-go through batching and compression. They are converted from the sink's
`map[string][]byte` in sorted key order by `kafkaProducer.WriteMessages`
([`pkg/sink/kafka.go`](../../pkg/sink/kafka.go)).

By default (`--sink-kafka-format json`), the message body is the same JSON
document `prism --json` prints. `--raw` leaves XDR base64-encoded in the body;
headers are unaffected.

### Avro, Protobuf, and Schema Evolution

When `--sink-kafka-format` is `avro` or `protobuf`, `prism` registers the
canonical `PrismRecord` schema (derived from [`schema/record.v1.json`](../../schema/record.v1.json))
under `<topic>-value` and prefixes every Kafka message with the Confluent
Schema Registry 5-byte wire header (`0x00` magic byte + 4-byte big-endian
schema ID; Protobuf messages also include the `0x00` message-index byte).

Schema evolution follows `BACKWARD` / `FULL` compatibility rules:

- **Optional fields only:** New top-level fields are added as nullable
  unions with `"default": null` in Avro (`["null", T]`) and `optional` fields
  with new field numbers in Protobuf `proto3`.
- **Never reuse or renumber:** Existing field names (Avro) and field numbers
  (Protobuf) are never renamed, retyped, or renumbered.
- **Lossless envelope:** `record_json` always carries the full `prism.record/v1`
  JSON payload so downstream consumers can read new record fields even before
  upgrading their generated Avro/Protobuf types.

---

## AMQP

```sh
prism events --contract CDLZF...CYSC --follow \
  --amqp-url amqp://guest:guest@localhost:5672/ \
  --amqp-queue soroban.events \
  --amqp-exchange stellar.events
```

AMQP messages are persistent (`DeliveryMode=persistent`) JSON bodies published
with publisher confirms. `MessageId` is the record ID, `Type` is the record
kind, and `Headers` carries the same `prism-*` metadata table as Kafka
(`amqp.Publishing.Headers`, converted in `pkg/sink/amqp.go`).

---

## NATS and JetStream

```sh
prism events --contract CDLZF...CYSC --follow \
  --sink-nats nats://localhost:4222 --nats-jetstream
```

The NATS sink publishes the same JSON record to a templated subject. With
JetStream, `Nats-Msg-Id` is set to the record ID so broker-side deduplication
works across redelivery and reconnects.

---

## Filtering and idempotency recipes

- **Route without parsing JSON:** consume `prism-kind` and `prism-contract-id`
  headers in Kafka Streams, ksqlDB, Kafka Connect SMTs, or RabbitMQ exchange
  headers.
- **Idempotent writes:** use `prism-record-id` as the Kafka message ID or as a
  primary-key upsert key; on AMQP use both `MessageId` and
  `prism-record-id`.
- **Schema migration:** check `prism-schema` and branch before decoding fields.
- **Ledger windowing:** parse `prism-ledger` as an unsigned decimal integer;
  it needs no JSON parse and is cheap to sort or range-filter.
- **Drop the header overhead:** `--kafka-headers=false` leaves the body
  unchanged and only omits the metadata headers.
