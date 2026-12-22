# Machine-readable API descriptions

| File | Describes |
|---|---|
| [`asyncapi.yaml`](asyncapi.yaml) | AsyncAPI 3.0. The live streams of `prism serve`: Server-Sent Events at `/events` (`--serve-sse`) and WebSocket at `/events` and `/ws` (`--serve-ws`). Covers the record payload, the WebSocket subscription messages and their replies, bearer authentication and SSE replay. |
| [`openapi.yaml`](openapi.yaml) | OpenAPI 3.0. The plain HTTP endpoints: the HTTP contract of `GET /events` (query filters, `Last-Event-ID`, status codes), the `--health-port` probes (`/healthz`, `/readyz`, `/metrics`) and the `--metrics-addr` Prometheus exposition. |

The gRPC stream of `--serve-grpc` is described by the protobuf definitions
in [`proto/`](../../proto).

The human-readable guide to the same endpoints is
[Real-time web streaming with SSE and WebSockets](../tutorials/web_streaming_sse_websocket.md).

## Generating clients

Both files are standard documents, so the usual generators read them, for
example:

```sh
# OpenAPI: any OpenAPI 3.0 generator
openapi-generator-cli generate -i docs/api/openapi.yaml -g go -o ./prismclient

# AsyncAPI: the AsyncAPI generator and its templates
asyncapi generate fromTemplate docs/api/asyncapi.yaml @asyncapi/html-template -o ./asyncapi-docs
```

## How they are kept correct

`go test ./internal/apispec/ ./pkg/sink/` (and the **Validate the API specs**
step of CI) checks that:

- each document validates against its specification's official JSON
  Schema (OpenAPI 3.0, AsyncAPI 3.0.0). The schemas are vendored in
  `internal/apispec/testdata`, so the check runs offline;
- every `$ref` resolves, OpenAPI operation IDs are unique and every operation
  documents a success response, an AsyncAPI operation only uses its own
  channel's messages, and every message example matches its schema;
- the documented paths and methods are exactly the routes the handlers
  serve. `sink.SSEPaths`, `sink.WebSocketPaths`, `sink.PrometheusPath` and
  `stream.HealthPaths` declare the routes, the handlers route by them, and
  the test probes each handler with every HTTP method;
- the members of the record and subscription schemas are exactly the JSON
  members the sinks encode and decode.

A change to a route, a method, or a wire type that leaves these files behind
fails the build. Update the spec in the same pull request.
