# gRPC Streaming API and Protobuf Client Integration

`prism serve` can expose its live record stream as a **gRPC server-streaming
service** over HTTP/2, next to (or in place of) its SSE and WebSocket
endpoints. Downstream services in Go, Python, Rust, Java or any other language
with gRPC support can subscribe with a generated client and get records as
soon as prism emits them, with no HTTP polling or SSE parsing.

Implementation:

- [`proto/prism.proto`](../../proto/prism.proto): the service contract
- [`pkg/sink/grpc.go`](../../pkg/sink/grpc.go): `GRPCSink`, which is both a
  prism sink and the `PrismStream` server
- [`internal/cli/serve.go`](../../internal/cli/serve.go): `--serve-grpc`
  wiring (`startBroadcasts`)

---

## Starting the server

```sh
prism serve --serve-grpc 127.0.0.1:50051 --contract CBGSB... --follow
```

`--serve-grpc` takes a listen address. It can be combined with `--sse` and
`--ws`, and every endpoint gets the same records:

```sh
prism serve \
  --serve-grpc 0.0.0.0:50051 \
  --sse 127.0.0.1:8080 \
  --contract CBGSB... --topic 'AAAAAQ==,*' \
  --state-file /var/lib/prism/serve.state --resume
```

`prism serve` reuses everything `prism events` provides: RPC filters
(`--contract`, `--topic`, `--type`), `--state-file`/`--resume`, failover
across multiple `--rpc-url`s, `--dedup-window`, `--health-port`, and panic
restarts with `--max-restarts`. The gRPC listener is bound before streaming
starts, so a bad or occupied address fails straight away.

**Transport security.** With no TLS flags the server speaks plaintext HTTP/2
(h2c); bind it to loopback or a private network, or configure TLS:

```sh
prism serve --serve-grpc 127.0.0.1:50051 \
  --tls-cert /etc/prism/server.crt --tls-key /etc/prism/server.key \
  --tls-client-ca /etc/prism/client-ca.pem \
  --serve-auth-token "$PRISM_SERVE_AUTH_TOKEN" --contract CBGSB...
```

- `--serve-auth-token` (or `PRISM_SERVE_AUTH_TOKEN`) requires gRPC metadata
  `authorization: Bearer <token>`. Missing or wrong tokens receive
  `codes.Unauthenticated`, are counted in `prism_auth_rejections_total`, and the
  token is never logged.
- `--tls-client-ca` enables mTLS: clients must present a certificate signed by
  that CA.
- A startup warning is printed when a gRPC listener is bound to a non-loopback
  address without TLS or token auth.

Server reflection is optional. Enable it with `--serve-reflection ADDR` for debugging with grpcurl.

## Slow-client policy and configurable queue size

Each subscriber has a bounded queue (default 128 records). When a client falls
behind, the policy configured by `--grpc-slow-client` (default `disconnect`)
determines what happens:

- **`disconnect`** (default): the subscriber is disconnected with
  `codes.ResourceExhausted` so it reconnects and resumes from `after_id`.
  Other subscribers keep receiving.
- **`drop`**: the record is dropped for that subscriber and the drop counter
  `prism_grpc_dropped_records_total` is incremented.

The queue size is configurable with `--grpc-queue-size` (0 uses the default of
128).

---

## Protobuf specification

```protobuf
syntax = "proto3";

package prism.v1;

option go_package = "github.com/stellar-optics/stellar-prism/proto;prismpb";

service PrismStream {
  rpc StreamEvents(EventRequest)   returns (stream EventResponse);
  rpc StreamLedgers(LedgerRequest) returns (stream LedgerResponse);
}

message EventRequest {
  string contract_id = 1;          // legacy single contract selector
  repeated string contract_ids = 2;
  repeated string topic_patterns = 3;
  string filter_expr = 4;
  repeated string event_types = 5; // contract, system, diagnostic
  string after_id = 6;
  uint32 from_ledger = 7;
}
message LedgerRequest  { uint32 from_ledger = 1; }
message EventResponse  {
  string id = 1; uint32 ledger = 2; int64 closed_at_unix_ms = 3;
  bytes record_json = 4; string tx_hash = 5; string contract_id = 6;
  repeated string topics_xdr = 7; string value_xdr = 8;
}
message LedgerResponse { string id = 1; uint32 ledger = 2; int64 closed_at_unix_ms = 3; bytes record_json = 4; }
```

### Compatibility rules (`prism.v1`)

- Field numbers and wire types are never changed or reused.
- New request fields are optional and keep the previous behaviour when unset.
- `contract_id` (field 1) stays supported for old clients. It is combined with
  `contract_ids` (the two are ORed).
- New response fields are additive; clients must ignore unknown fields.
- Breaking changes require a new package version (`prism.v2`).

### `PrismStream` service

| RPC | Request | Streams | Carries |
|---|---|---|---|
| `StreamEvents` | `EventRequest` | `EventResponse` | records with `kind: "event"` |
| `StreamLedgers` | `LedgerRequest` | `LedgerResponse` | records with `kind: "ledger"` |

> **What `prism serve` feeds today.** `serve` runs the events pipeline, so
> only `StreamEvents` gets records from it. `StreamLedgers` is part of the
> contract and is served by `GRPCSink` for any embedding that emits ledger
> records, but against `prism serve` it stays open and sends nothing.
> There is no transactions RPC in `prism.v1` yet. Use `prism transactions
> --json` or the Kafka/NATS sinks for transaction feeds.

### Request messages

| Message | Field | Type | Behaviour |
|---|---|---|---|
| `EventRequest` | `contract_id` | `string` | Legacy single contract selector. Empty: every event. Combined (ORed) with `contract_ids` |
| `EventRequest` | `contract_ids` | `repeated string` | Transitively watch several contracts in one stream |
| `EventRequest` | `topic_patterns` | `repeated string` | Decoded topic patterns such as `transfer,*`; any match passes. Invalid patterns fail with `InvalidArgument` |
| `EventRequest` | `filter_expr` | `string` | Expression over `value`, `topics`, `contract`, `type`, `tx`, `ledger`; compiled before streaming, invalid expressions return `InvalidArgument` |
| `EventRequest` | `event_types` | `repeated string` | `contract`, `system` or `diagnostic`; empty means all |
| `EventRequest` | `after_id` | `string` | Replay events after this record ID from the bounded 1,024-record replay history, then continue live. An ID no longer in history fails with `FailedPrecondition` |
| `EventRequest` | `from_ledger` | `uint32` | Replay buffered events at or after this ledger, then continue live. Ignored when `after_id` is set. Older than the oldest buffered event fails with `OutOfRange` (the message names the oldest available ledger); newer than anything buffered streams live |
| `LedgerRequest` | `from_ledger` | `uint32` | Replay buffered ledger records at or after this ledger from the 1,024-record ledger replay window, then continue live. Older than the oldest buffered ledger fails with `OutOfRange`; newer streams live |

### Response messages

`EventResponse` and `LedgerResponse` have the same shape:

| Field | Type | Meaning |
|---|---|---|
| `id` | `string` | prism's stable record ID (for events, the RPC event ID, e.g. `0000512340-0000000001`). Sorts in stream order. Use it for deduplication and `after_id` |
| `ledger` | `uint32` | Ledger sequence |
| `closed_at_unix_ms` | `int64` | Ledger close time, Unix milliseconds |
| `record_json` | `bytes` | The complete record, encoded **exactly** like a `prism events --json --raw` NDJSON line (UTF-8 JSON, no trailing newline) |
| `tx_hash` | `string` | Typed event field: emitting transaction hash (empty for non-event records) |
| `contract_id` | `string` | Typed event field: emitting contract strkey |
| `topics_xdr` | `repeated string` | Typed event field: base64 ScVal topics in order |
| `value_xdr` | `string` | Typed event field: base64 ScVal payload |

The typed fields cover what you need for routing and ordering without
parsing JSON. `record_json` carries the full payload. For an event:

```json
{
  "kind": "event",
  "id": "0000512340-0000000001",
  "ledger": 512340,
  "time": "2026-11-20T09:14:05Z",
  "type": "contract",
  "contract": "CBGSB...",
  "tx": "a3f1...",
  "txIndex": 3,
  "opIndex": 0,
  "topicsXdr": ["AAAADwAAAAh0cmFuc2Zlcg==", "AAAAEgAAAAA..."],
  "valueXdr": "AAAACgAAAAAAAAAAAAAAAAAHoSA="
}
```

Topics and values arrive as **base64 XDR `ScVal`s** (`topicsXdr`,
`valueXdr`). The gRPC path skips decoding to keep server-side cost low.
Decode them in the client with an XDR library (`github.com/stellar/go-stellar-sdk/xdr`,
`stellar-sdk` for Python/JS, `stellar-xdr` for Rust), or pipe them through
`lens decode`.

The JSON shape is versioned with the NDJSON output, which is documented and
covered by tests in `pkg/sink`. New fields may be added, so clients should
ignore unknown keys.

---

## Subscription filtering

Filtering happens at three levels. Use the earliest level that can express
what you need:

| Level | Where | What it can match | Cost |
|---|---|---|---|
| 1. RPC filters | `prism serve` flags | `--contract` (≤ 5 per RPC call; more are split across calls), `--topic` segment patterns, `--type`, `--topic-regex`, `--filter-expr` | Records that don't match never leave the RPC or the prism process |
| 2. Per-subscriber | `EventRequest` | `contract_id`/`contract_ids`, `topic_patterns`, `event_types`, `filter_expr` | Compiled per subscription in `GRPCSink.StreamEvents`; invalid patterns/expressions return `InvalidArgument` before any record is sent |
| 3. Client-side | your code | Anything in `record_json` (topics, values, tx hash) | Every record crosses the wire |

### Per-subscriber filters

Run one `prism serve` that watches every contract any client might need, and
let each client narrow to its own contracts, topics, event types or expression:

```sh
prism serve --serve-grpc 127.0.0.1:50051 \
  --contract CAAAA... --contract CBBBB... --contract CCCCC...
```

A client sending `EventRequest{contract_ids: ["CBBBB...", "CCCCC..."]}` gets
those two contracts. A client sending `EventRequest{contract_id: "CBBBB..."}`
still works and gets `CBBBB...`. An empty request gets all three.

`topic_patterns` uses prism's decoded topic pattern engine (`transfer`, `*`,
`transfer,*`, `prefix:TEXT`, `re:REGEX`). `filter_expr` uses the same
expression engine as `prism events --filter-expr` (`value > 100`,
`topics[0].symbol == "transfer"`). `event_types` accepts `contract`, `system`
and `diagnostic`.

```go
stream, err := client.StreamEvents(ctx, &prismpb.EventRequest{
    ContractIds:   []string{"CAAAA...", "CBBBB..."},
    TopicPatterns: []string{"transfer,*"},
    FilterExpr:    `value > 100`,
    EventTypes:    []string{"contract"},
})
```

```python
request = prism_pb2.EventRequest(
    contract_ids=["CAAAA...", "CBBBB..."],
    topic_patterns=["transfer,*"],
    filter_expr="value > 100",
    event_types=["contract"],
)
```

Server-wide filters still work on `prism serve`: `--contract`, `--topic`,
`--type`, `--topic-regex` and `--filter-expr`. Records rejected by those never
leave the RPC or the prism process.

---

## Delivery semantics

- **Live by default, bounded replay with `after_id` or `from_ledger`.** A
  subscriber with neither gets records emitted *after* it subscribed. Setting
  `from_ledger` replays the buffered records at or after that ledger (events
  and ledgers each keep their own 1,024-record window) and fails with
  `codes.OutOfRange`, naming the oldest buffered ledger, if the ledger has
  aged out. Replay and live delivery are joined under one lock, so nothing is
  missed or repeated at the seam. Set
  `EventRequest{after_id: "<last id>"}` to replay the records after that ID
  from the server's in-memory 1,024-record event replay window and then
  continue live; if the ID has aged out the server returns
  `codes.FailedPrecondition`. For longer history, backfill with
  `prism events --from <ledger> --json` and drop duplicates by `id`.
- **Bounded per-subscriber queue.** Each subscriber has a configurable buffer
  (default 128 records). If a client falls that far behind, the slow-client
  policy applies (see `--grpc-slow-client`): under the default `disconnect`
  policy the subscriber is disconnected with `codes.ResourceExhausted`; under
  `drop` the record is dropped for that subscriber and counted in
  `prism_grpc_dropped_records_total`. A slow consumer can never stall prism or
  the other subscribers. If you can't afford to lose records, keep the receive
  loop fast (hand records to a local queue) or use a durable sink
  (`--kafka-*`, `--nats-*`, `--pg-dsn`).
- **Ordering.** Records arrive in prism's emit order: ledger order, and within
  a ledger the RPC's event order. Compare `id`s to check.
- **Shutdown.** When prism stops, every stream ends cleanly with status `OK`
  (EOF in clients) after `GracefulStop`. Clients should reconnect with backoff.
  Crash restarts under `--max-restarts` start a fresh listener.

---

## Generating client stubs

The `.proto` file is self-contained. Copy `proto/prism.proto` into your client
project, or reference the repository directly.

| Language | Generator |
|---|---|
| Go | Import `github.com/stellar-optics/stellar-prism/proto` (stubs are checked in), or run `protoc --go_out=. --go-grpc_out=. prism.proto` |
| Python | `python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. prism.proto` |
| Rust | `tonic-build` in `build.rs` |
| Java/Kotlin | `protoc-gen-grpc-java` / the `com.google.protobuf` Gradle plugin |
| Node | `@grpc/proto-loader` (dynamic) or `grpc-tools` |

---

## Go client

A complete program: subscribe to one contract, decode the record JSON, filter
by topic on the client, and reconnect with backoff.

```go
// Command prism-grpc-client subscribes to a prism gRPC event stream.
//
//	go run . -addr 127.0.0.1:50051 -contract CBGSB... -topic AAAADwAAAAh0cmFuc2Zlcg==
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"os"
	"os/signal"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	prismpb "github.com/stellar-optics/stellar-prism/proto"
)

// eventRecord is the subset of record_json this client uses. Unknown fields
// are ignored, so new prism fields never break it.
type eventRecord struct {
	ID        string   `json:"id"`
	Ledger    uint32   `json:"ledger"`
	Contract  string   `json:"contract"`
	TxHash    string   `json:"tx"`
	TopicsXDR []string `json:"topicsXdr"`
	ValueXDR  string   `json:"valueXdr"`
}

func main() {
	addr := flag.String("addr", "127.0.0.1:50051", "prism --serve-grpc address")
	contract := flag.String("contract", "", "only this contract (empty: all)")
	topic := flag.String("topic", "", "only events whose first topic is this base64 ScVal (empty: all)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("dial %s: %v", *addr, err)
	}
	defer conn.Close()
	client := prismpb.NewPrismStreamClient(conn)

	backoff := time.Second
	for ctx.Err() == nil {
		err := subscribe(ctx, client, *contract, *topic)
		if ctx.Err() != nil {
			return
		}
		log.Printf("stream ended: %v; reconnecting in %s", err, backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func subscribe(ctx context.Context, client prismpb.PrismStreamClient, contract, topic string) error {
	req := &prismpb.EventRequest{ContractIds: []string{contract}}
	if contract == "" {
		req.ContractIds = nil
	}
	if topic != "" {
		req.TopicPatterns = []string{topic}
	}
	if md, ok := metadata.FromOutgoingContext(ctx); ok && len(md.Get("authorization")) > 0 {
		// Authentication metadata is attached by the caller.
	} else if token := os.Getenv("PRISM_SERVE_AUTH_TOKEN"); token != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	}
	stream, err := client.StreamEvents(ctx, req)
	if err != nil {
		return err
	}
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return errors.New("server closed the stream")
		}
		if err != nil {
			return err
		}

		var rec eventRecord
		if err := json.Unmarshal(msg.GetRecordJson(), &rec); err != nil {
			log.Printf("skipping %s: %v", msg.GetId(), err)
			continue
		}
		if topic != "" && (len(rec.TopicsXDR) == 0 || rec.TopicsXDR[0] != topic) {
			continue
		}
		closed := time.UnixMilli(msg.GetClosedAtUnixMs()).UTC()
		log.Printf("ledger=%d closed=%s id=%s contract=%s tx=%s topics=%d",
			msg.GetLedger(), closed.Format(time.RFC3339), msg.GetId(),
			rec.Contract, rec.TxHash, len(rec.TopicsXDR))
	}
}
```

`go.mod`:

```
module example.com/prism-grpc-client

go 1.24

require (
	github.com/stellar-optics/stellar-prism v0.1.0 // or a commit pseudo-version
	google.golang.org/grpc v1.75.0
)
```

To decode `valueXdr` into a typed value:

```go
import "github.com/stellar/go-stellar-sdk/xdr"

var v xdr.ScVal
if err := xdr.SafeUnmarshalBase64(rec.ValueXDR, &v); err == nil && v.Type == xdr.ScValTypeScvI128 {
	amount := v.MustI128() // Int128Parts{Hi, Lo}
	_ = amount
}
```

---

## Python client

Install the dependencies and generate the stubs:

```sh
python -m venv .venv && . .venv/bin/activate
pip install grpcio grpcio-tools
curl -LO https://raw.githubusercontent.com/stellar-optics/stellar-prism/main/proto/prism.proto
mkdir -p proto && mv prism.proto proto/
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. proto/prism.proto
# produces proto/prism_pb2.py and proto/prism_pb2_grpc.py
touch proto/__init__.py
```

`client.py`:

```python
"""Subscribe to a prism gRPC event stream.

    python client.py --addr 127.0.0.1:50051 --contract CBGSB... \
        --topic AAAADwAAAAh0cmFuc2Zlcg==
"""
import argparse
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

import grpc

from proto import prism_pb2, prism_pb2_grpc


def subscribe(stub, contract: str, topic: str) -> None:
    request = prism_pb2.EventRequest(contract_ids=[contract] if contract else [])
    if topic:
        request.topic_patterns.append(topic)
    # Optional authentication:
    # metadata = [("authorization", f"Bearer {token}")]
    for msg in stub.StreamEvents(request, metadata=metadata):
        record = json.loads(msg.record_json)
        topics = record.get("topicsXdr", [])
        if topic and (not topics or topics[0] != topic):
            continue
        closed = datetime.fromtimestamp(msg.closed_at_unix_ms / 1000, tz=timezone.utc)
        print(
            f"ledger={msg.ledger} closed={closed.isoformat()} id={msg.id} "
            f"contract={record.get('contract')} tx={record.get('tx')} "
            f"value={record.get('valueXdr')}",
            flush=True,
        )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--addr", default="127.0.0.1:50051")
    parser.add_argument("--contract", default="", help="only this contract (empty: all)")
    parser.add_argument("--topic", default="", help="first-topic base64 ScVal (empty: all)")
    parser.add_argument("--token", default=os.environ.get("PRISM_SERVE_AUTH_TOKEN", ""))
    args = parser.parse_args()
    global metadata, token
    token = args.token
    metadata = [("authorization", f"Bearer {token}")] if token else []

    signal.signal(signal.SIGINT, lambda *_: sys.exit(0))

    backoff = 1.0
    while True:
        with grpc.insecure_channel(args.addr) as channel:
            stub = prism_pb2_grpc.PrismStreamStub(channel)
            try:
                subscribe(stub, args.contract, args.topic)
                print("server closed the stream", file=sys.stderr)
                backoff = 1.0
            except grpc.RpcError as err:
                print(f"stream error: {err.code().name}: {err.details()}", file=sys.stderr)
        time.sleep(backoff)
        backoff = min(backoff * 2, 30.0)


if __name__ == "__main__":
    sys.exit(main())
```

To decode `valueXdr`, use `stellar_sdk.xdr.SCVal.from_xdr(record["valueXdr"])`
from the [`stellar-sdk`](https://pypi.org/project/stellar-sdk/) package.

---

## Testing locally

```sh
# Terminal 1: serve testnet events over gRPC
prism serve --network testnet --serve-grpc 127.0.0.1:50051 --follow

# Terminal 2: inspect with grpcurl (enable reflection with --serve-reflection)
grpcurl -plaintext localhost:50051 list
grpcurl -plaintext -d '{"contract_id": ""}' 127.0.0.1:50051 prism.v1.PrismStream/StreamEvents
```

grpcurl prints `recordJson` base64-encoded, since it is a `bytes` field.
Pipe it through `jq -r .recordJson | base64 -d` to read it.

---

## Production notes

- **Health:** combine `--serve-grpc` with `--health-port` and point your
  orchestrator's probes at `/readyz`. The gRPC server doesn't implement
  `grpc.health.v1`.
- **Load balancing:** gRPC streams are long-lived HTTP/2 connections, so
  L4 balancers pin a client to one instance. Every prism instance streams the
  same data, which makes that harmless. Use `--ha-lease-file` if only one
  instance should poll RPC.
- **Fan-out cost:** each record is JSON-encoded once per subscriber. With
  hundreds of subscribers, put a broker in between (`--nats-*`, `--kafka-*`)
  and keep a few gRPC consumers.
