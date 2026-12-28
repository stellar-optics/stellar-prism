# prism command reference

<!-- BEGIN GENERATED COMMANDS -->
## Global flags

Accepted by every command.

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

## Commands

### prism abi

Fetch a contract's WASM bytecode through getLedgerEntries, parse the
Soroban spec embedded in its contractspecv0 custom section, and render
functions, types and events with human-readable argument names.

The lookup is two RPC calls: the contract instance names the WASM hash, and
the code entry carries the bytecode. No other network access is made. --spec
replaces the lookup with a local WASM or contract spec JSON file; otherwise
specs are cached in memory and on disk under --spec-cache-dir with a
configurable TTL to avoid redundant RPC requests.

With --function, only that function is shown. Repeating --arg decodes actual
base64 ScVal arguments against the function's parameter names and types, so
an event or invocation can be read without translating the wire shape by
hand.

```text
prism abi <contract-id> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--arg` | stringArray | — | base64 ScVal argument to decode; repeatable and requires --function |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--function` | string | — | show only this function and decode any --arg values against it |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--spec` | string | — | read the contract spec from a local .wasm or .json file instead of RPC |
| `--spec-cache-dir` | string | `~/.cache/prism/specs` | directory to cache parsed contract specs on disk (empty disables disk cache) |
| `--spec-cache-ttl` | duration | `24h0m0s` | TTL for cached contract specs (default: 24h) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
# List everything the contract exposes
  prism abi CBGSB...

  # Show one function and decode its arguments
  prism abi CBGSB... --function transfer \
    --arg AAAAAwAAAAc= --arg AAAAAwAAAAo=

  # Read a local build artifact without touching RPC
  prism abi CBGSB... --spec ./target/wasm32-unknown-unknown/release/c.wasm
```

#### prism abi diff

Resolve two contract specs, compare them, and report added, removed and
changed functions, struct fields, union variants, enum variants, error codes
and events. Each change is classified as compatible or breaking for consumers
of prism's decoded output.

Each side can be a contract ID (its current on-chain WASM), a WASM hash
(64 hex characters), or a local .wasm / spec .json file. When a side needs
RPC, the client is opened only for that lookup.

Exit code 2 means at least one breaking change was found, so the command can
gate CI.

```text
prism abi diff <old> <new> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit the diff as JSON |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
prism abi diff ./old.wasm ./new.wasm
  prism abi diff CBGSB... CBGSC...
  prism abi diff <old-wasm-hash> <new-wasm-hash> --json
```

#### prism abi encode

Encode --arg name=value pairs against a function's spec types and print
base64 ScVals ready to paste into stellar contract invoke or a test harness.
Arguments may be given in any order, but every input needs exactly one value.
--spec reads the contract spec from a local .wasm or .json file.

```text
prism abi encode <contract-id> <function> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--arg` | stringArray | — | argument as name=value; repeatable and checked against the function spec |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--spec` | string | — | read the contract spec from a local .wasm or .json file instead of RPC |
| `--spec-cache-dir` | string | `~/.cache/prism/specs` | directory to cache parsed contract specs on disk (empty disables disk cache) |
| `--spec-cache-ttl` | duration | `24h0m0s` | TTL for cached contract specs (default: 24h) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
prism abi encode CBGSB... set_count --arg count=7
  prism abi encode CBGSB... transfer --arg to=CBGSB... --arg amount=1000
```

#### prism abi inspect

Resolve a contract's on-chain spec and print its complete interface.

The markdown view is deliberately plain text with no colour codes, so it can
be pasted into an issue or a document as-is. Function and argument docstrings
are shown next to parameter types and return types.

With --json the same information is emitted as a stable object for editors and
other tooling.

```text
prism abi inspect <contract-id> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit the ABI inspection as JSON |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
# Human-readable markdown
  prism abi inspect CBGSB...

  # Structured output for tooling
  prism abi inspect CBGSB... --json | jq '.functions[].name'
```

### prism aggregate

Aggregate Soroban contract events into time-windowed metrics.

Supported window durations: 10s, 30s, 1m, 5m, 15m, 1h (e.g., --window 1m)

Supported metrics:
  count                    - number of events in window
  sum:<field>              - sum of numeric field (e.g., sum:value.amount)
  avg:<field>              - average of numeric field
  min:<field>              - minimum of numeric field
  max:<field>              - maximum of numeric field
  unique_count:<field>     - count of unique values for field (e.g., unique_count:topics[0].symbol)

Multiple --metric flags can be specified. Each window emits one aggregate record per contract.

```text
prism aggregate [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | when to commit the stream position to --state-file or the cursor store: "page" (after every page), "ledger" (also at every ledger boundary, so a crash replays at most the ledger in progress; see --checkpoint-batch) or "record" (after every record) |
| `--checkpoint-batch` | duration | `250ms` | with --checkpoint ledger, commit the ledgers that complete within this long of the last checkpoint together, with one flush and one state write (0 commits every ledger boundary on its own) |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--contract` | stringSlice | — | contract ID to watch; repeatable, up to 5 |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-archive-url` | string | — | alias for --archive-url |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--ha-backend` | string | — | leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set) |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-holder` | string | — | holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid) |
| `--ha-k8s-lease-name` | string | — | Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name) |
| `--ha-k8s-namespace` | string | — | Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace) |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-lease-name` | string | `prism-leader` | logical lease name/key for postgres, redis, and kubernetes HA backends |
| `--ha-pg-dsn` | string | — | PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $PRISM_PG_DSN) |
| `--ha-pg-table` | string | `prism_leases` | PostgreSQL table holding leader leases for --ha-backend postgres |
| `--ha-redis-url` | string | — | Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL) |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-headers` | bool | `true` | attach prism-* metadata headers to Kafka messages |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-schema-registry-ca` | string | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | string | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | bool | — | skip TLS certificate verification for Schema Registry |
| `--kafka-schema-registry-key` | string | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-password` | string | — | Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD) |
| `--kafka-schema-registry-token` | string | — | Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN) |
| `--kafka-schema-registry-url` | string | — | Confluent-compatible Schema Registry URL (required for avro and protobuf) |
| `--kafka-schema-registry-user` | string | — | Schema Registry HTTP Basic auth username |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume or archive may recover (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metric` | stringArray | — | metric to compute: count, sum:<field>, avg:<field>, min:<field>, max:<field>, unique_count:<field>; repeatable |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `200` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--sample` | float64 | — | fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables) |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kafka-format` | string | `json` | Kafka message value encoding: "json", "avro", or "protobuf" |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-allow-rewind` | bool | — | accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot) |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-endpoint` | string | — | override the KMS endpoint URL |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default from AWS SDK config or us-east-1) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-ca` | string | — | path to PEM CA bundle for verifying Redis TLS certificates |
| `--state-redis-cert` | string | — | path to PEM client certificate for Redis mTLS |
| `--state-redis-cert-key` | string | — | alias for --state-redis-key-file |
| `--state-redis-cluster` | bool | — | enable Redis Cluster MOVED/ASK redirect handling |
| `--state-redis-idle-timeout` | duration | — | close pooled Redis connections idle longer than this (0 uses 5m) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-key-file` | string | — | path to PEM client private key for Redis mTLS (also --state-redis-cert-key) |
| `--state-redis-pool-size` | int | — | maximum idle Redis connections kept for reuse (0 uses 4) |
| `--state-redis-sentinel` | stringSlice | — | Redis Sentinel address(es) (host:port) for master discovery |
| `--state-redis-sentinel-master` | string | — | Redis Sentinel master name |
| `--state-redis-timeout` | duration | — | default I/O timeout for each Redis command and dial (0 uses 5s) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--topic` | stringArray | — | topic filter as comma-separated base64 ScVals, with "*" and "**" wildcards; repeatable, up to 5 |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--type` | stringSlice | — | event type to include: contract, system or diagnostic (default: all) |
| `--until-ledger` | uint32 | — | stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound) |
| `--until-time` | string | — | stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until) |
| `--wal-dir` | string | — | directory for the write-ahead log that journals in-flight pages before sink delivery |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--window` | string | — | time window for aggregation (e.g., 10s, 1m, 5m, 1h) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Count events per contract per minute
  prism aggregate --contract CBGSB... --window 1m --metric count

  # Sum and avg of transfer amounts over 5-minute windows
  prism aggregate --contract CBGSB... --window 5m --metric "sum:value.amount" --metric "avg:value.amount"

  # Unique senders per contract per hour
  prism aggregate --contract CBGSB... --window 1h --metric "unique_count:value.from"
```

### prism audit

Validate the integrity of an NDJSON stream dump.

Checks that:
- No ledger sequences were skipped
- Event IDs are strictly increasing
- No duplicate event IDs exist
- Timestamps are monotonically non-decreasing

Examples:

  # Validate NDJSON from stdin
  cat events.ndjson | prism audit

  # Validate a specific file
  prism audit /data/events/2026-10-20.ndjson

  # Skip a header line before validating
  tail -n +2 events.ndjson | prism audit

```text
prism audit [file|--] [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--file` | string | — | path to NDJSON file to audit (defaults to stdin) |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

### prism audit-verify

Verify the integrity of an audit trail written with --sink-audit.

Every audited record is hashed together with the hash of the record before
it, so a change to any record changes every hash after it. The checkpoints
written along the way are signed, which is what catches a trail that was
edited and re-hashed from the beginning.

Checks that:
- Every record still hashes to the value that was written with it
- Every record links to the record before it, so nothing was deleted
- Every signed checkpoint matches the chain it covers and still verifies
- The trail is signed with the expected key, when one is given

Examples:

  # Verify an audit trail
  prism audit-verify /var/log/prism/audit.log

  # Verify a trail against a known public key
  prism audit-verify --public-key /etc/prism/audit.pub /var/log/prism/audit.log

  # Print the key a trail is signed with, so it can be pinned elsewhere
  prism audit-verify --print-public-key /var/log/prism/audit.log

  # Verify a trail from stdin
  cat audit.log | prism audit-verify

```text
prism audit-verify [file|--] [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--file` | string | — | path to the audit trail to verify (defaults to stdin) |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--print-public-key` | bool | — | print the PEM public key the trail is signed with |
| `--public-key` | string | — | path to a PEM public key the trail must be signed with |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

### prism benchmark

Generate records at a fixed rate, or as fast as the sinks accept them, and
report throughput, latency and memory allocation for the configured sinks.

A rate of zero runs at maximum speed. Every sink flag the streaming commands
accept works here too, so the same flags that configure ingestion in production
configure the benchmark: a webhook, Elasticsearch, NATS, S3 or GCS archive,
Parquet or SQS/SNS/PubSub destination is measured exactly as it would be
written to.

Use --source replay:DIR to replay captured records instead of generating them.
The directory is walked for .json, .ndjson and .jsonl files; a JSON file may
hold one record or an array of records, an NDJSON file one record per line. The
fixtures repeat until the duration elapses. Files are ordered by path, so a
replay is reproducible.

--cpu-profile and --mem-profile record a pprof profile of the measured run, which
is how a deployment's CPU and memory limits are sized against real throughput.

```text
prism benchmark [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--cpu-profile` | string | — | write a pprof CPU profile covering the measured run to this file |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--duration` | duration | `30s` | run the benchmark for this long |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--mem-profile` | string | — | write a pprof heap profile at the end of the run to this file |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--rate` | int | — | records per second to generate (0 runs at maximum speed) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--source` | string | `synthetic` | load source: "synthetic" or "replay:DIR" to replay captured fixture records |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Measure encoding throughput against the in-process sink
  prism benchmark --duration 30s

  # Drive a webhook at 5,000 records per second for one minute
  prism benchmark --rate 5000 --duration 1m --webhook-url https://worker.example/events

  # Replay captured ledger batches into a local Elasticsearch
  prism benchmark --source replay:./testdata/ledgers --duration 5m --sink-es-url http://localhost:9200
```

### prism completion

Generate an autocompletion script for prism.

The script includes static command and flag completion, plus suggestions for
enumerated flag values such as --color, --type and --gap-strategy. Source the
output in your shell's startup file, for example:

  prism completion bash > /etc/bash_completion.d/prism
  prism completion zsh  > "${fpath[1]}/_prism"
  prism completion fish > ~/.config/fish/completions/prism.fish

```text
prism completion [bash|zsh|fish|powershell]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
# Bash, loaded for the current session
  source <(prism completion bash)

  # Zsh
  prism completion zsh > "${fpath[1]}/_prism"

  # Fish
  prism completion fish > ~/.config/fish/completions/prism.fish

  # PowerShell
  prism completion powershell | Out-String | Invoke-Expression
```

### prism config

Show or validate the resolved prism configuration

```text
prism config [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

#### prism config show

Print the configuration a command would run with, as YAML.

Every value is annotated with where it came from: flag, env:PRISM_X,
file:/path or default, following the usual precedence (CLI flag >
PRISM_* environment > config file > default). Secret values are
redacted. Flags after -- are parsed as the target command's own flags,
so their effect on precedence can be inspected without streaming:

  prism config show events -- --page-size 500

```text
prism config show [command] [-- <flags>] [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

#### prism config validate

Load and validate a config file without contacting any network service.

With no argument the file given by --config is validated, or the
discovered files (<user config dir>/prism/config.yaml merged with
./.prism.yaml) when --config is not set. Unknown keys are reported
with their line number; values are checked through the same flag
parsing a real command would use. Exits non-zero on any problem.

```text
prism config validate [file] [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

### prism contracts

Watch contract storage changes, restoration and deployment activity, including TTL live-until ledgers and low-TTL warnings. TTL entries expose their ledger key hash, since RPC does not associate them with contract IDs in transaction metadata. TTL warnings use 1000 remaining ledgers by default; change this with --ttl-warning-ledgers or the persistent and temporary overrides (durations such as 7d use 5 seconds per ledger).

```text
prism contracts [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | when to commit the stream position to --state-file or the cursor store: "page" (after every page), "ledger" (also at every ledger boundary, so a crash replays at most the ledger in progress; see --checkpoint-batch) or "record" (after every record) |
| `--checkpoint-batch` | duration | `250ms` | with --checkpoint ledger, commit the ledgers that complete within this long of the last checkpoint together, with one flush and one state write (0 commits every ledger boundary on its own) |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-archive-url` | string | — | alias for --archive-url |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--ha-backend` | string | — | leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set) |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-holder` | string | — | holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid) |
| `--ha-k8s-lease-name` | string | — | Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name) |
| `--ha-k8s-namespace` | string | — | Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace) |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-lease-name` | string | `prism-leader` | logical lease name/key for postgres, redis, and kubernetes HA backends |
| `--ha-pg-dsn` | string | — | PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $PRISM_PG_DSN) |
| `--ha-pg-table` | string | `prism_leases` | PostgreSQL table holding leader leases for --ha-backend postgres |
| `--ha-redis-url` | string | — | Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL) |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-headers` | bool | `true` | attach prism-* metadata headers to Kafka messages |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-schema-registry-ca` | string | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | string | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | bool | — | skip TLS certificate verification for Schema Registry |
| `--kafka-schema-registry-key` | string | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-password` | string | — | Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD) |
| `--kafka-schema-registry-token` | string | — | Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN) |
| `--kafka-schema-registry-url` | string | — | Confluent-compatible Schema Registry URL (required for avro and protobuf) |
| `--kafka-schema-registry-user` | string | — | Schema Registry HTTP Basic auth username |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume or archive may recover (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--network-passphrase` | string | `Test SDF Network ; September 2015` | network passphrase for contract ID derivation |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--sample` | float64 | — | fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables) |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kafka-format` | string | `json` | Kafka message value encoding: "json", "avro", or "protobuf" |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-allow-rewind` | bool | — | accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot) |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-endpoint` | string | — | override the KMS endpoint URL |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default from AWS SDK config or us-east-1) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-ca` | string | — | path to PEM CA bundle for verifying Redis TLS certificates |
| `--state-redis-cert` | string | — | path to PEM client certificate for Redis mTLS |
| `--state-redis-cert-key` | string | — | alias for --state-redis-key-file |
| `--state-redis-cluster` | bool | — | enable Redis Cluster MOVED/ASK redirect handling |
| `--state-redis-idle-timeout` | duration | — | close pooled Redis connections idle longer than this (0 uses 5m) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-key-file` | string | — | path to PEM client private key for Redis mTLS (also --state-redis-cert-key) |
| `--state-redis-pool-size` | int | — | maximum idle Redis connections kept for reuse (0 uses 4) |
| `--state-redis-sentinel` | stringSlice | — | Redis Sentinel address(es) (host:port) for master discovery |
| `--state-redis-sentinel-master` | string | — | Redis Sentinel master name |
| `--state-redis-timeout` | duration | — | default I/O timeout for each Redis command and dial (0 uses 5s) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--ttl-warning-ledgers` | string | — | remaining TTL threshold for warnings: a ledger count or duration such as 7d (5s per ledger; 0 disables; default: 1000 ledgers) |
| `--ttl-warning-persistent` | string | — | alias for --ttl-warning-persistent-ledgers |
| `--ttl-warning-persistent-ledgers` | string | — | remaining TTL threshold for persistent entries; overrides --ttl-warning-ledgers (0 disables) |
| `--ttl-warning-temporary` | string | — | alias for --ttl-warning-temporary-ledgers |
| `--ttl-warning-temporary-ledgers` | string | — | remaining TTL threshold for temporary entries; overrides --ttl-warning-ledgers (0 disables) |
| `--until-ledger` | uint32 | — | stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound) |
| `--until-time` | string | — | stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until) |
| `--wal-dir` | string | — | directory for the write-ahead log that journals in-flight pages before sink delivery |
| `--watch` | stringSlice | — | contract ID to watch; repeatable |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism contracts --watch CDLZF... --follow
  prism contracts --follow --watch CDLZF... --json
```

### prism diff

Diff two transactions fetched from RPC, or follow path-level changes to
one contract's storage as new ledger updates arrive.

Transaction mode compares envelopes, results, and transaction metadata using
stellar-xdr-lens. Contract mode uses transaction ledger metadata to compare
successive contract data entries.

--envelope-only  Compare only the transaction envelopes (XDR).
--meta-only      Compare only the transaction metadata (results).

Example:

  # Diff two transactions
  prism diff TXHASH1 TXHASH2

  # Diff envelopes only
  prism diff TXHASH1 TXHASH2 --envelope-only

  # Diff metadata only
  prism diff TXHASH1 TXHASH2 --meta-only

  # Follow path-level changes to contract storage
  prism diff --contract CDLZ... --follow

```text
prism diff [<txHash1> <txHash2>] [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | when to commit the stream position to --state-file or the cursor store: "page" (after every page), "ledger" (also at every ledger boundary, so a crash replays at most the ledger in progress; see --checkpoint-batch) or "record" (after every record) |
| `--checkpoint-batch` | duration | `250ms` | with --checkpoint ledger, commit the ledgers that complete within this long of the last checkpoint together, with one flush and one state write (0 commits every ledger boundary on its own) |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--contract` | string | — | follow structural storage diffs for this contract |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--envelope-only` | bool | — | Compare only the transaction envelopes |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-archive-url` | string | — | alias for --archive-url |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--ha-backend` | string | — | leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set) |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-holder` | string | — | holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid) |
| `--ha-k8s-lease-name` | string | — | Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name) |
| `--ha-k8s-namespace` | string | — | Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace) |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-lease-name` | string | `prism-leader` | logical lease name/key for postgres, redis, and kubernetes HA backends |
| `--ha-pg-dsn` | string | — | PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $PRISM_PG_DSN) |
| `--ha-pg-table` | string | `prism_leases` | PostgreSQL table holding leader leases for --ha-backend postgres |
| `--ha-redis-url` | string | — | Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL) |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-headers` | bool | `true` | attach prism-* metadata headers to Kafka messages |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-schema-registry-ca` | string | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | string | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | bool | — | skip TLS certificate verification for Schema Registry |
| `--kafka-schema-registry-key` | string | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-password` | string | — | Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD) |
| `--kafka-schema-registry-token` | string | — | Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN) |
| `--kafka-schema-registry-url` | string | — | Confluent-compatible Schema Registry URL (required for avro and protobuf) |
| `--kafka-schema-registry-user` | string | — | Schema Registry HTTP Basic auth username |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume or archive may recover (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--meta-only` | bool | — | Compare only the transaction metadata |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--sample` | float64 | — | fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables) |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kafka-format` | string | `json` | Kafka message value encoding: "json", "avro", or "protobuf" |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-allow-rewind` | bool | — | accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot) |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-endpoint` | string | — | override the KMS endpoint URL |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default from AWS SDK config or us-east-1) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-ca` | string | — | path to PEM CA bundle for verifying Redis TLS certificates |
| `--state-redis-cert` | string | — | path to PEM client certificate for Redis mTLS |
| `--state-redis-cert-key` | string | — | alias for --state-redis-key-file |
| `--state-redis-cluster` | bool | — | enable Redis Cluster MOVED/ASK redirect handling |
| `--state-redis-idle-timeout` | duration | — | close pooled Redis connections idle longer than this (0 uses 5m) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-key-file` | string | — | path to PEM client private key for Redis mTLS (also --state-redis-cert-key) |
| `--state-redis-pool-size` | int | — | maximum idle Redis connections kept for reuse (0 uses 4) |
| `--state-redis-sentinel` | stringSlice | — | Redis Sentinel address(es) (host:port) for master discovery |
| `--state-redis-sentinel-master` | string | — | Redis Sentinel master name |
| `--state-redis-timeout` | duration | — | default I/O timeout for each Redis command and dial (0 uses 5s) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--until-ledger` | uint32 | — | stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound) |
| `--until-time` | string | — | stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until) |
| `--wal-dir` | string | — | directory for the write-ahead log that journals in-flight pages before sink delivery |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

### prism dlq

Replay dead-lettered records captured in the dead letter queue.

The command reads DLQ entries from a file (--dlq-file) or directory (--dlq-dir),
filters them by stage, since ledger, or record ID, and re-emits them through
the same sink chain used by streaming commands.

Entries with stage: "flush" (no record) are silently skipped.

Records can be filtered with:
  --stage <stage>       only entries with this stage ("validation", "delivery", "flush")
  --since <ledger>      only entries from this ledger sequence onwards
  --record-id <id>      only entries with this record ID

By default, replayed records are written to the same sink type that captured
them originally. Use --dry-run to print what would be sent without actually
emitting records.

On success, replayed entries are moved to <file>.replayed (or deleted with --delete).
Failed entries stay with an incremented attempt count.

Examples:
  # Replay from a DLQ file into the default sink
  prism dlq replay /var/lib/prism/events.dlq.ndjson

  # Replay from a directory, dry-run mode
  prism dlq replay /var/lib/prism/dlq/ --dry-run

  # Replay only delivery-stage failures
  prism dlq replay /var/lib/prism/events.dlq.ndjson --stage delivery

  # Delete successfully replayed entries
  prism dlq replay /var/lib/prism/events.dlq.ndjson --delete

```text
prism dlq replay <file|dir> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--delete` | bool | — | delete successfully replayed entries instead of moving to .replayed |
| `--dlq-dir` | string | — | path to the DLQ directory (one file per record) |
| `--dlq-file` | string | — | path to the DLQ NDJSON file |
| `--dry-run` | bool | — | print what would be sent without emitting |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--record-id` | string | — | only entries with this record ID |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | string | — | only entries from this ledger sequence onwards |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--stage` | string | — | only entries with this stage ("validation", "delivery", "flush") |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

### prism doctor

doctor runs diagnostic health checks against Soroban RPC nodes, configured sinks,
state directories, and system file descriptor limits to verify operational readiness.

It exits 0 if all required checks pass, or 1 if any critical checks fail.

```text
prism doctor [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--cloud-bucket` | string | — | S3 or GCS cloud storage bucket to test |
| `--cloud-url` | string | — | custom cloud storage endpoint URL |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (host:port) to test connectivity |
| `--kafka-topic` | string | — | Kafka topic for sink connectivity |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pg-dsn` | string | — | alias for --timescale-dsn (also @/path/to/file or --pg-dsn-file) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint to test connectivity |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | `.prism.state` | state directory or file path to check permissions and locking |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB connection string to test connectivity (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
# Test default or environment configuration
  prism doctor

  # Test against a specific RPC URL and testnet
  prism doctor --rpc-url https://soroban-testnet.stellar.org --network testnet

  # Test specific config file and sinks
  prism doctor --config /path/to/.prism.yaml
  prism doctor --timescale-dsn "$DATABASE_URL" --state-file .prism.state
```

### prism events

Stream Soroban contract events, decoded as they arrive.

Without --follow this drains what the server already has and exits, which is
useful in a pipeline. With --follow it keeps going, reconnecting through
dropped connections without losing or repeating events.

Topic filters are evaluated by the server and use its wildcard syntax: "*"
matches exactly one segment, and "**" matches zero or more and must come
last. The semantics are identical to `stellar events --topic`.

Use --filter-expr for client-side predicates over decoded values and topics,
or --topic-regex for regular expressions over decoded topic symbols and
strings. --watchlist reads contract IDs from a file and reloads it whenever it
changes, so contracts can be added or removed without restarting a --follow
stream; addresses beyond the RPC limit of five are queried in coordinated
groups.

Events are retained by RPC for roughly 24 hours, so --from cannot reach
further back than that. If the stream ever falls behind that window, prism
reports the missed ledger range and exits 2 rather than skipping silently.

Bound a run with --until-ledger (alias --to-ledger) or --until-time (alias
--until, RFC3339). Both bounds are inclusive: events in the bound ledger, or
in a ledger that closed exactly at the bound time, are emitted, and the first
event past the bound ends the run. Prism exits 0 once the range is exhausted.
Without --follow, if the network has not reached the bound yet, it prints how
far it got and exits 2, so a script can tell a finished range from one to
retry later; with --follow it waits for the bound instead.

With --pg-dsn the position is committed to PostgreSQL after every record, so
an interrupted run resumes where it stopped instead of starting over.

With --state-file the position reached is recorded after every page, and a
background pruner keeps that file from growing without bound. Add --resume to
start the next run where the last one stopped.

```text
prism events [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--aggregate` | bool | — | print rolling throughput (event count, events/sec, unique senders) over a sliding --window instead of each event |
| `--aggregate-interval` | duration | `10s` | how often --aggregate prints a window summary |
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive |
| `--asset` | stringSlice | — | Stellar asset to watch as CODE:ISSUER or native; resolves the SAC contract ID offline and filters on it |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | when to commit the stream position to --state-file or the cursor store: "page" (after every page), "ledger" (also at every ledger boundary, so a crash replays at most the ledger in progress; see --checkpoint-batch) or "record" (after every record) |
| `--checkpoint-batch` | duration | `250ms` | with --checkpoint ledger, commit the ledgers that complete within this long of the last checkpoint together, with one flush and one state write (0 commits every ledger boundary on its own) |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--contract` | stringSlice | — | contract ID to watch; repeatable, up to 5 |
| `--contracts-file` | string | — | alias for --watchlist |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--decode-spec` | bool | — | resolve each contract's ABI through RPC and render events with their declared field names (falls back to the wire shape when no spec is published) |
| `--dedup-persist` | int | `256` | save this many of the most recent --dedup-window fingerprints with each --state-file checkpoint, so a restart or failover does not re-emit them (0 disables) |
| `--dedup-window` | int | `10000` | drop re-polled duplicate events, remembering this many recent fingerprints (default 10000; 0 disables) |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--exclude-contract` | stringSlice | — | contract ID to exclude; repeatable |
| `--exclude-topic` | stringArray | — | topic to exclude: base64 ScVal or symbol string (e.g., 'transfer'); repeatable |
| `--fanout-dir` | string | — | write each watched contract's events to its own NDJSON file in this directory, in addition to the main output |
| `--filter-expr` | string | — | client-side boolean expression evaluated against decoded event payloads |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-archive-url` | string | — | alias for --archive-url |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--ha-backend` | string | — | leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set) |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-holder` | string | — | holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid) |
| `--ha-k8s-lease-name` | string | — | Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name) |
| `--ha-k8s-namespace` | string | — | Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace) |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-lease-name` | string | `prism-leader` | logical lease name/key for postgres, redis, and kubernetes HA backends |
| `--ha-pg-dsn` | string | — | PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $PRISM_PG_DSN) |
| `--ha-pg-table` | string | `prism_leases` | PostgreSQL table holding leader leases for --ha-backend postgres |
| `--ha-redis-url` | string | — | Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL) |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--include-fee-events` | bool | — | include CAP-67 transaction-level fee events (off by default) |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-headers` | bool | `true` | attach prism-* metadata headers to Kafka messages |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-schema-registry-ca` | string | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | string | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | bool | — | skip TLS certificate verification for Schema Registry |
| `--kafka-schema-registry-key` | string | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-password` | string | — | Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD) |
| `--kafka-schema-registry-token` | string | — | Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN) |
| `--kafka-schema-registry-url` | string | — | Confluent-compatible Schema Registry URL (required for avro and protobuf) |
| `--kafka-schema-registry-user` | string | — | Schema Registry HTTP Basic auth username |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume or archive may recover (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-rate` | float64 | — | maximum events per second to emit (0 disables) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `200` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--sample` | float64 | — | fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables) |
| `--sample-rate` | float64 | — | fraction of matching events to emit deterministically (0.0 to 1.0; 0 disables) |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kafka-format` | string | `json` | Kafka message value encoding: "json", "avro", or "protobuf" |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--spec` | string | — | decode matching events with a local contract spec (.wasm or .json) instead of an RPC lookup |
| `--sse` | string | — | alias for --serve-sse |
| `--state-allow-rewind` | bool | — | accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot) |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-endpoint` | string | — | override the KMS endpoint URL |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default from AWS SDK config or us-east-1) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-ca` | string | — | path to PEM CA bundle for verifying Redis TLS certificates |
| `--state-redis-cert` | string | — | path to PEM client certificate for Redis mTLS |
| `--state-redis-cert-key` | string | — | alias for --state-redis-key-file |
| `--state-redis-cluster` | bool | — | enable Redis Cluster MOVED/ASK redirect handling |
| `--state-redis-idle-timeout` | duration | — | close pooled Redis connections idle longer than this (0 uses 5m) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-key-file` | string | — | path to PEM client private key for Redis mTLS (also --state-redis-cert-key) |
| `--state-redis-pool-size` | int | — | maximum idle Redis connections kept for reuse (0 uses 4) |
| `--state-redis-sentinel` | stringSlice | — | Redis Sentinel address(es) (host:port) for master discovery |
| `--state-redis-sentinel-master` | string | — | Redis Sentinel master name |
| `--state-redis-timeout` | duration | — | default I/O timeout for each Redis command and dial (0 uses 5s) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--topic` | stringArray | — | topic filter as comma-separated base64 ScVals, with "*" and "**" wildcards; repeatable, up to 5 |
| `--topic-pattern` | stringArray | — | client-side topic pattern over decoded topics: exact text, "transfer*", "[transfer, *]", "*", "**", "prefix:TEXT", "re:REGEX", or "*" and "?" globs; repeatable |
| `--topic-regex` | stringArray | — | client-side topic rule as segment-index:regexp; repeatable and all rules must match |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--type` | stringSlice | — | event type to include: contract, system or diagnostic (default: all) |
| `--until-ledger` | uint32 | — | stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound) |
| `--until-time` | string | — | stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until) |
| `--wal-dir` | string | — | directory for the write-ahead log that journals in-flight pages before sink delivery |
| `--watchlist` | string | — | read contract IDs from this file (one per line, # comments allowed) and hot-reload it while streaming; lifts the 5-contract limit |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--window` | duration | `1m0s` | sliding window length for --aggregate (e.g. 30s, 1m, 5m) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Follow one contract
  prism events --contract CBGSB... --follow

  # Filter by topic, taking the last 20 and exiting
  prism events --contract CBGSB... --topic 'AAAAAQ==,*' --limit 20

  # NDJSON into jq
  prism events --contract CBGSB... --follow --json | jq -r '.contract'

  # Backfill a closed range: ledgers 100 to 200 inclusive, then exit 0
  prism events --contract CBGSB... --from 100 --to-ledger 200

  # Filter decoded payload values locally
  prism events --filter-expr 'value.amount > 1000000000 && topics[0].symbol == "transfer"'

  # Match related topic names and hot-reload a larger contract set
  prism events --watchlist /etc/prism/watchlist.txt --topic-regex '0:^transfer.*,1:.*' --follow

  # Backfill from a ledger then keep following
  prism events --from 1234567 --follow

  # Rolling throughput over the last minute, printed every 10s
  prism events --watchlist ./watchlist.txt --follow --aggregate --window 1m

  # Resume across restarts with a durable cursor in PostgreSQL
  prism events --contract CBGSB... --follow --pg-dsn "$PRISM_PG_DSN"

  # Durable cursor: resume where the previous run stopped
  prism events --contract CBGSB... --follow --state-file ./prism.state.json

  # Reprocess the last 500 ledgers, then keep following
  prism events --contract CBGSB... --rewind 500 --follow
```

### prism fee-stats

Stream fee-market telemetry for each ledger close: base fee, base reserve,
fee pool, circulating coins, rolling fee averages, capacity usage and surge
pricing status, plus per-operation inclusion fee distributions (min, mode,
p10, p50, p90, p95, p99, max) for both the fee charged and the fee bid.

The table output shows min/mode/p10/p50/p95 of the inclusion fee charged;
--json emits the full distributions under inclusionFeeCharged and
inclusionFeeBid for automated bidders.

```text
prism fee-stats [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | when to commit the stream position to --state-file or the cursor store: "page" (after every page), "ledger" (also at every ledger boundary, so a crash replays at most the ledger in progress; see --checkpoint-batch) or "record" (after every record) |
| `--checkpoint-batch` | duration | `250ms` | with --checkpoint ledger, commit the ledgers that complete within this long of the last checkpoint together, with one flush and one state write (0 commits every ledger boundary on its own) |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-archive-url` | string | — | alias for --archive-url |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--ha-backend` | string | — | leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set) |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-holder` | string | — | holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid) |
| `--ha-k8s-lease-name` | string | — | Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name) |
| `--ha-k8s-namespace` | string | — | Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace) |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-lease-name` | string | `prism-leader` | logical lease name/key for postgres, redis, and kubernetes HA backends |
| `--ha-pg-dsn` | string | — | PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $PRISM_PG_DSN) |
| `--ha-pg-table` | string | `prism_leases` | PostgreSQL table holding leader leases for --ha-backend postgres |
| `--ha-redis-url` | string | — | Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL) |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-headers` | bool | `true` | attach prism-* metadata headers to Kafka messages |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-schema-registry-ca` | string | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | string | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | bool | — | skip TLS certificate verification for Schema Registry |
| `--kafka-schema-registry-key` | string | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-password` | string | — | Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD) |
| `--kafka-schema-registry-token` | string | — | Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN) |
| `--kafka-schema-registry-url` | string | — | Confluent-compatible Schema Registry URL (required for avro and protobuf) |
| `--kafka-schema-registry-user` | string | — | Schema Registry HTTP Basic auth username |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume or archive may recover (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `50` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--sample` | float64 | — | fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables) |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kafka-format` | string | `json` | Kafka message value encoding: "json", "avro", or "protobuf" |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-allow-rewind` | bool | — | accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot) |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-endpoint` | string | — | override the KMS endpoint URL |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default from AWS SDK config or us-east-1) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-ca` | string | — | path to PEM CA bundle for verifying Redis TLS certificates |
| `--state-redis-cert` | string | — | path to PEM client certificate for Redis mTLS |
| `--state-redis-cert-key` | string | — | alias for --state-redis-key-file |
| `--state-redis-cluster` | bool | — | enable Redis Cluster MOVED/ASK redirect handling |
| `--state-redis-idle-timeout` | duration | — | close pooled Redis connections idle longer than this (0 uses 5m) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-key-file` | string | — | path to PEM client private key for Redis mTLS (also --state-redis-cert-key) |
| `--state-redis-pool-size` | int | — | maximum idle Redis connections kept for reuse (0 uses 4) |
| `--state-redis-sentinel` | stringSlice | — | Redis Sentinel address(es) (host:port) for master discovery |
| `--state-redis-sentinel-master` | string | — | Redis Sentinel master name |
| `--state-redis-timeout` | duration | — | default I/O timeout for each Redis command and dial (0 uses 5s) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--until-ledger` | uint32 | — | stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound) |
| `--until-time` | string | — | stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until) |
| `--wal-dir` | string | — | directory for the write-ahead log that journals in-flight pages before sink delivery |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism fee-stats --follow
  prism fee-stats --follow --json
  prism fee-stats --from 1234567 --json
```

### prism gendocs

Generate reference documentation for every prism command.

"markdown" writes one .md file per command into --dir, suitable for a static
site, and updates command_reference.md between its generated markers. "man"
writes one roff man page per command, suitable for installation under
/usr/share/man/man1.

```text
prism gendocs [man|markdown]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dir` | string | `docs` | directory to write generated documentation into |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
prism gendocs markdown --dir docs/reference
  prism gendocs man --dir docs/man
```

### prism generate-types

Fetch a contract's WASM bytecode from RPC and generate idiomatic Go
structs and unpacking functions for every event type defined in its ABI.

The contract's custom WASM section contains ScSpecEntry entries that describe
each event's topics and values. This command parses those specifications and
emit Go code that eliminates the need for manual type-assertion boilerplate
when consuming prism streams.

Example:

  # Generate types for a contract
  prism generate-types --contract CDLZF3MA... --out ./events_gen.go

  # Generate types and write to a specific path
  prism generate-types --contract CDLZF3MA... --out ./pkg/events/events_gen.go

```text
prism generate-types --contract CDLZF... --out ./events_gen.go [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--contract` | string | — | contract ID to generate types for (required) |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--out` | string | — | output file path (required) |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

### prism health

Probe a Soroban RPC endpoint with getHealth and report its ledger latency.

One probe runs by default, so the command is safe in a cron job or a CI gate:
it exits 1 when the endpoint is not healthy or its latest ledger is older than
--max-ledger-age.

With --follow it checks every --interval until interrupted. A healthy result
resets the consecutive-failure count; --fail-after N makes the command exit 1
after N unhealthy checks in a row, while the default of 0 keeps watching.

The probe is a single getHealth call. No other endpoint is contacted, and the
command makes no RPC calls at all when validation fails.

```text
prism health [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--fail-after` | int | — | with --follow, exit after this many consecutive unhealthy checks (0 keeps watching) |
| `--follow` | bool | — | keep checking on an interval instead of exiting after one probe |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-timeout` | duration | `5s` | timeout for a single getHealth request |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--interval` | duration | `30s` | how long to wait between checks with --follow |
| `--json` | bool | — | emit one JSON object per check, one per line |
| `--max-ledger-age` | duration | `1m0s` | treat the endpoint as unhealthy when its latest ledger is older than this |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
# One probe, human-readable output
  prism health

  # A CI gate against testnet
  prism health --json

  # Watch a load-balanced endpoint, failing after three bad probes
  prism health --rpc-url $RPC_A --rpc-url $RPC_B \
    --follow --interval 10s --fail-after 3
```

### prism ledgers

Stream ledger close metadata as ledgers close.

Ledger metadata is large, so --compact is often what you want when watching
for liveness rather than reading contents.

With --pg-dsn the position is committed to PostgreSQL as the stream advances,
so an interrupted run resumes where it stopped.

With --state-file the position reached is recorded after every page, and a
background pruner keeps that file from growing without bound. Add --resume to
start the next run where the last one stopped.

```text
prism ledgers [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | when to commit the stream position to --state-file or the cursor store: "page" (after every page), "ledger" (also at every ledger boundary, so a crash replays at most the ledger in progress; see --checkpoint-batch) or "record" (after every record) |
| `--checkpoint-batch` | duration | `250ms` | with --checkpoint ledger, commit the ledgers that complete within this long of the last checkpoint together, with one flush and one state write (0 commits every ledger boundary on its own) |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--consensus` | bool | — | extract signed consensus value and close delta diagnostics (headers do not prove quorum health) |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--expected-validator` | stringSlice | — | expected value signer address; repeatable, requires --consensus |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-archive-url` | string | — | alias for --archive-url |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--ha-backend` | string | — | leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set) |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-holder` | string | — | holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid) |
| `--ha-k8s-lease-name` | string | — | Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name) |
| `--ha-k8s-namespace` | string | — | Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace) |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-lease-name` | string | `prism-leader` | logical lease name/key for postgres, redis, and kubernetes HA backends |
| `--ha-pg-dsn` | string | — | PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $PRISM_PG_DSN) |
| `--ha-pg-table` | string | `prism_leases` | PostgreSQL table holding leader leases for --ha-backend postgres |
| `--ha-redis-url` | string | — | Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL) |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-headers` | bool | `true` | attach prism-* metadata headers to Kafka messages |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-schema-registry-ca` | string | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | string | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | bool | — | skip TLS certificate verification for Schema Registry |
| `--kafka-schema-registry-key` | string | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-password` | string | — | Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD) |
| `--kafka-schema-registry-token` | string | — | Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN) |
| `--kafka-schema-registry-url` | string | — | Confluent-compatible Schema Registry URL (required for avro and protobuf) |
| `--kafka-schema-registry-user` | string | — | Schema Registry HTTP Basic auth username |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume or archive may recover (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `50` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--sample` | float64 | — | fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables) |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kafka-format` | string | `json` | Kafka message value encoding: "json", "avro", or "protobuf" |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-allow-rewind` | bool | — | accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot) |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-endpoint` | string | — | override the KMS endpoint URL |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default from AWS SDK config or us-east-1) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-ca` | string | — | path to PEM CA bundle for verifying Redis TLS certificates |
| `--state-redis-cert` | string | — | path to PEM client certificate for Redis mTLS |
| `--state-redis-cert-key` | string | — | alias for --state-redis-key-file |
| `--state-redis-cluster` | bool | — | enable Redis Cluster MOVED/ASK redirect handling |
| `--state-redis-idle-timeout` | duration | — | close pooled Redis connections idle longer than this (0 uses 5m) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-key-file` | string | — | path to PEM client private key for Redis mTLS (also --state-redis-cert-key) |
| `--state-redis-pool-size` | int | — | maximum idle Redis connections kept for reuse (0 uses 4) |
| `--state-redis-sentinel` | stringSlice | — | Redis Sentinel address(es) (host:port) for master discovery |
| `--state-redis-sentinel-master` | string | — | Redis Sentinel master name |
| `--state-redis-timeout` | duration | — | default I/O timeout for each Redis command and dial (0 uses 5s) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--until-ledger` | uint32 | — | stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound) |
| `--until-time` | string | — | stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until) |
| `--wal-dir` | string | — | directory for the write-ahead log that journals in-flight pages before sink delivery |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism ledgers --follow --compact
  prism ledgers --from 1234567 --limit 5 --json
```

### prism operations

Deconstruct transactions into deterministic operation records.

Use --type and --source-account to narrow the stream, and --follow to keep
watching new ledgers.

With --source horizon, operations are read from Horizon's /operations
text/event-stream endpoint instead of Soroban RPC. The bridge reconnects with
exponential backoff and preserves its Last-Event-ID cursor across drops.

```text
prism operations [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | when to commit the stream position to --state-file or the cursor store: "page" (after every page), "ledger" (also at every ledger boundary, so a crash replays at most the ledger in progress; see --checkpoint-batch) or "record" (after every record) |
| `--checkpoint-batch` | duration | `250ms` | with --checkpoint ledger, commit the ledgers that complete within this long of the last checkpoint together, with one flush and one state write (0 commits every ledger boundary on its own) |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-archive-url` | string | — | alias for --archive-url |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--ha-backend` | string | — | leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set) |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-holder` | string | — | holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid) |
| `--ha-k8s-lease-name` | string | — | Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name) |
| `--ha-k8s-namespace` | string | — | Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace) |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-lease-name` | string | `prism-leader` | logical lease name/key for postgres, redis, and kubernetes HA backends |
| `--ha-pg-dsn` | string | — | PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $PRISM_PG_DSN) |
| `--ha-pg-table` | string | `prism_leases` | PostgreSQL table holding leader leases for --ha-backend postgres |
| `--ha-redis-url` | string | — | Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL) |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--horizon-url` | string | — | Horizon base URL for --source horizon (default $PRISM_HORIZON_URL or https://horizon.stellar.org) |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-headers` | bool | `true` | attach prism-* metadata headers to Kafka messages |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-schema-registry-ca` | string | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | string | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | bool | — | skip TLS certificate verification for Schema Registry |
| `--kafka-schema-registry-key` | string | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-password` | string | — | Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD) |
| `--kafka-schema-registry-token` | string | — | Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN) |
| `--kafka-schema-registry-url` | string | — | Confluent-compatible Schema Registry URL (required for avro and protobuf) |
| `--kafka-schema-registry-user` | string | — | Schema Registry HTTP Basic auth username |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume or archive may recover (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--sample` | float64 | — | fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables) |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kafka-format` | string | `json` | Kafka message value encoding: "json", "avro", or "protobuf" |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--source` | string | `rpc` | record source: "rpc" (Soroban RPC) or "horizon" (Horizon operations SSE) |
| `--source-account` | stringSlice | — | operation source account to include; repeatable |
| `--sse` | string | — | alias for --serve-sse |
| `--state-allow-rewind` | bool | — | accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot) |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-endpoint` | string | — | override the KMS endpoint URL |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default from AWS SDK config or us-east-1) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-ca` | string | — | path to PEM CA bundle for verifying Redis TLS certificates |
| `--state-redis-cert` | string | — | path to PEM client certificate for Redis mTLS |
| `--state-redis-cert-key` | string | — | alias for --state-redis-key-file |
| `--state-redis-cluster` | bool | — | enable Redis Cluster MOVED/ASK redirect handling |
| `--state-redis-idle-timeout` | duration | — | close pooled Redis connections idle longer than this (0 uses 5m) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-key-file` | string | — | path to PEM client private key for Redis mTLS (also --state-redis-cert-key) |
| `--state-redis-pool-size` | int | — | maximum idle Redis connections kept for reuse (0 uses 4) |
| `--state-redis-sentinel` | stringSlice | — | Redis Sentinel address(es) (host:port) for master discovery |
| `--state-redis-sentinel-master` | string | — | Redis Sentinel master name |
| `--state-redis-timeout` | duration | — | default I/O timeout for each Redis command and dial (0 uses 5s) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--type` | stringSlice | — | operation type to include, such as payment or invoke_host_function |
| `--until-ledger` | uint32 | — | stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound) |
| `--until-time` | string | — | stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until) |
| `--wal-dir` | string | — | directory for the write-ahead log that journals in-flight pages before sink delivery |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism operations --type payment --type invoke_host_function --follow
  prism operations --source-account G... --json
  prism operations --source horizon --horizon-url https://horizon.stellar.org --follow
```

### prism replay

Download and parse historical ledger close metadata directly from Stellar
history archive buckets (GZ/XDR files) offline, without contacting live RPC nodes.

Historical records can be streamed to stdout or fanned out into any configured sink
(Parquet, ClickHouse, PostgreSQL, Kafka, etc.).

```text
prism replay --archive-url <url> --start-ledger <N> --end-ledger <M> [sink_flags] [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of Stellar history archive |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--concurrency` | int | `4` | concurrent download workers |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--end-ledger` | uint32 | — | end ledger sequence (inclusive) |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--start-ledger` | uint32 | — | start ledger sequence (inclusive) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Replay a range of ledgers to stdout as JSON
  prism replay --archive-url https://history.stellar.org/prd/core-live/core_live_001 \
    --start-ledger 1000 --end-ledger 2000 --json

  # Replay into partitioned Parquet files offline
  prism replay --archive-url file:///data/stellar-archive \
    --start-ledger 50000 --end-ledger 60000 --sink-parquet-dir ./parquet_history

  # Replay directly into ClickHouse
  prism replay --archive-url https://history.stellar.org/prd/core-live/core_live_001 \
    --start-ledger 100000 --end-ledger 200000 --clickhouse-addr 127.0.0.1:9000
```

### prism rewind

Rewind a state file so a stream can replay records

```text
prism rewind [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--back` | uint32 | — | number of ledgers to rewind |
| `--by` | string | — | distance to rewind: a ledger count (1000) or wall-clock duration (1h, 30m, 2h) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | state file to rewind |
| `--stream-id` | string | — | stream to rewind in a shared state file (optional when the file holds a single stream) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--to-ledger` | uint32 | — | ledger to replay from |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
# Rewind the cursor by 1000 ledgers
  prism rewind --state-file state.json --by 1000

  # Rewind the cursor by 1 hour (~720 ledgers)
  prism rewind --state-file state.json --by 1h

  # Rewind a specific stream in a shared state file to an exact ledger
  prism rewind --state-file state.json --stream-id events_amm --to-ledger 100000
```

### prism serve

Serve live contract events at /events over HTTP SSE or WebSocket. WebSockets also accept /ws.

```text
prism serve [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--aggregate` | bool | — | print rolling throughput (event count, events/sec, unique senders) over a sliding --window instead of each event |
| `--aggregate-interval` | duration | `10s` | how often --aggregate prints a window summary |
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive |
| `--asset` | stringSlice | — | Stellar asset to watch as CODE:ISSUER or native; resolves the SAC contract ID offline and filters on it |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | when to commit the stream position to --state-file or the cursor store: "page" (after every page), "ledger" (also at every ledger boundary, so a crash replays at most the ledger in progress; see --checkpoint-batch) or "record" (after every record) |
| `--checkpoint-batch` | duration | `250ms` | with --checkpoint ledger, commit the ledgers that complete within this long of the last checkpoint together, with one flush and one state write (0 commits every ledger boundary on its own) |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--contract` | stringSlice | — | contract ID to watch; repeatable, up to 5 |
| `--contracts-file` | string | — | alias for --watchlist |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--decode-spec` | bool | — | resolve each contract's ABI through RPC and render events with their declared field names (falls back to the wire shape when no spec is published) |
| `--dedup-persist` | int | `256` | save this many of the most recent --dedup-window fingerprints with each --state-file checkpoint, so a restart or failover does not re-emit them (0 disables) |
| `--dedup-window` | int | `10000` | drop re-polled duplicate events, remembering this many recent fingerprints (default 10000; 0 disables) |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--exclude-contract` | stringSlice | — | contract ID to exclude; repeatable |
| `--exclude-topic` | stringArray | — | topic to exclude: base64 ScVal or symbol string (e.g., 'transfer'); repeatable |
| `--fanout-dir` | string | — | write each watched contract's events to its own NDJSON file in this directory, in addition to the main output |
| `--filter-expr` | string | — | client-side boolean expression evaluated against decoded event payloads |
| `--follow` | bool | `true` | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-archive-url` | string | — | alias for --archive-url |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--ha-backend` | string | — | leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set) |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-holder` | string | — | holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid) |
| `--ha-k8s-lease-name` | string | — | Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name) |
| `--ha-k8s-namespace` | string | — | Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace) |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-lease-name` | string | `prism-leader` | logical lease name/key for postgres, redis, and kubernetes HA backends |
| `--ha-pg-dsn` | string | — | PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $PRISM_PG_DSN) |
| `--ha-pg-table` | string | `prism_leases` | PostgreSQL table holding leader leases for --ha-backend postgres |
| `--ha-redis-url` | string | — | Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL) |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--include-fee-events` | bool | — | include CAP-67 transaction-level fee events (off by default) |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-headers` | bool | `true` | attach prism-* metadata headers to Kafka messages |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-schema-registry-ca` | string | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | string | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | bool | — | skip TLS certificate verification for Schema Registry |
| `--kafka-schema-registry-key` | string | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-password` | string | — | Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD) |
| `--kafka-schema-registry-token` | string | — | Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN) |
| `--kafka-schema-registry-url` | string | — | Confluent-compatible Schema Registry URL (required for avro and protobuf) |
| `--kafka-schema-registry-user` | string | — | Schema Registry HTTP Basic auth username |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume or archive may recover (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-rate` | float64 | — | maximum events per second to emit (0 disables) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-restarts` | int | — | maximum stream restarts after panics (0 means unlimited) |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `200` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--sample` | float64 | — | fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables) |
| `--sample-rate` | float64 | — | fraction of matching events to emit deterministically (0.0 to 1.0; 0 disables) |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kafka-format` | string | `json` | Kafka message value encoding: "json", "avro", or "protobuf" |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--spec` | string | — | decode matching events with a local contract spec (.wasm or .json) instead of an RPC lookup |
| `--sse` | string | — | alias for --serve-sse |
| `--state-allow-rewind` | bool | — | accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot) |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-endpoint` | string | — | override the KMS endpoint URL |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default from AWS SDK config or us-east-1) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-ca` | string | — | path to PEM CA bundle for verifying Redis TLS certificates |
| `--state-redis-cert` | string | — | path to PEM client certificate for Redis mTLS |
| `--state-redis-cert-key` | string | — | alias for --state-redis-key-file |
| `--state-redis-cluster` | bool | — | enable Redis Cluster MOVED/ASK redirect handling |
| `--state-redis-idle-timeout` | duration | — | close pooled Redis connections idle longer than this (0 uses 5m) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-key-file` | string | — | path to PEM client private key for Redis mTLS (also --state-redis-cert-key) |
| `--state-redis-pool-size` | int | — | maximum idle Redis connections kept for reuse (0 uses 4) |
| `--state-redis-sentinel` | stringSlice | — | Redis Sentinel address(es) (host:port) for master discovery |
| `--state-redis-sentinel-master` | string | — | Redis Sentinel master name |
| `--state-redis-timeout` | duration | — | default I/O timeout for each Redis command and dial (0 uses 5s) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--topic` | stringArray | — | topic filter as comma-separated base64 ScVals, with "*" and "**" wildcards; repeatable, up to 5 |
| `--topic-pattern` | stringArray | — | client-side topic pattern over decoded topics: exact text, "transfer*", "[transfer, *]", "*", "**", "prefix:TEXT", "re:REGEX", or "*" and "?" globs; repeatable |
| `--topic-regex` | stringArray | — | client-side topic rule as segment-index:regexp; repeatable and all rules must match |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--type` | stringSlice | — | event type to include: contract, system or diagnostic (default: all) |
| `--until-ledger` | uint32 | — | stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound) |
| `--until-time` | string | — | stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until) |
| `--wal-dir` | string | — | directory for the write-ahead log that journals in-flight pages before sink delivery |
| `--watchlist` | string | — | read contract IDs from this file (one per line, # comments allowed) and hot-reload it while streaming; lifts the 5-contract limit |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--window` | duration | `1m0s` | sliding window length for --aggregate (e.g. 30s, 1m, 5m) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism serve --ws 127.0.0.1:8081
  prism serve --sse 127.0.0.1:8080 --contract CBGSB...
  prism serve --sse 127.0.0.1:8443 --tls-cert /path/to/cert.pem --tls-key /path/to/key.pem --tls-auto-reload
```

#### prism serve token

Mint a short-lived scoped URL token for browser SSE/WebSocket clients

```text
prism serve token [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

### prism simulate

Simulate a base64 TransactionEnvelope at each newly observed ledger
head and report its return value, resource use, footprint, authorization
requirements and diagnostic events. Simulation failures are included verbatim.

```text
prism simulate [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | when to commit the stream position to --state-file or the cursor store: "page" (after every page), "ledger" (also at every ledger boundary, so a crash replays at most the ledger in progress; see --checkpoint-batch) or "record" (after every record) |
| `--checkpoint-batch` | duration | `250ms` | with --checkpoint ledger, commit the ledgers that complete within this long of the last checkpoint together, with one flush and one state write (0 commits every ledger boundary on its own) |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--envelope` | string | — | alias for --tx-envelope |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-archive-url` | string | — | alias for --archive-url |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--ha-backend` | string | — | leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set) |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-holder` | string | — | holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid) |
| `--ha-k8s-lease-name` | string | — | Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name) |
| `--ha-k8s-namespace` | string | — | Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace) |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-lease-name` | string | `prism-leader` | logical lease name/key for postgres, redis, and kubernetes HA backends |
| `--ha-pg-dsn` | string | — | PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $PRISM_PG_DSN) |
| `--ha-pg-table` | string | `prism_leases` | PostgreSQL table holding leader leases for --ha-backend postgres |
| `--ha-redis-url` | string | — | Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL) |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-headers` | bool | `true` | attach prism-* metadata headers to Kafka messages |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-schema-registry-ca` | string | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | string | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | bool | — | skip TLS certificate verification for Schema Registry |
| `--kafka-schema-registry-key` | string | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-password` | string | — | Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD) |
| `--kafka-schema-registry-token` | string | — | Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN) |
| `--kafka-schema-registry-url` | string | — | Confluent-compatible Schema Registry URL (required for avro and protobuf) |
| `--kafka-schema-registry-user` | string | — | Schema Registry HTTP Basic auth username |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume or archive may recover (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `1` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--sample` | float64 | — | fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables) |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kafka-format` | string | `json` | Kafka message value encoding: "json", "avro", or "protobuf" |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-allow-rewind` | bool | — | accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot) |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-endpoint` | string | — | override the KMS endpoint URL |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default from AWS SDK config or us-east-1) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-ca` | string | — | path to PEM CA bundle for verifying Redis TLS certificates |
| `--state-redis-cert` | string | — | path to PEM client certificate for Redis mTLS |
| `--state-redis-cert-key` | string | — | alias for --state-redis-key-file |
| `--state-redis-cluster` | bool | — | enable Redis Cluster MOVED/ASK redirect handling |
| `--state-redis-idle-timeout` | duration | — | close pooled Redis connections idle longer than this (0 uses 5m) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-key-file` | string | — | path to PEM client private key for Redis mTLS (also --state-redis-cert-key) |
| `--state-redis-pool-size` | int | — | maximum idle Redis connections kept for reuse (0 uses 4) |
| `--state-redis-sentinel` | stringSlice | — | Redis Sentinel address(es) (host:port) for master discovery |
| `--state-redis-sentinel-master` | string | — | Redis Sentinel master name |
| `--state-redis-timeout` | duration | — | default I/O timeout for each Redis command and dial (0 uses 5s) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--tx-envelope` | string | — | base64 TransactionEnvelope to simulate |
| `--until-ledger` | uint32 | — | stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound) |
| `--until-time` | string | — | stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until) |
| `--wal-dir` | string | — | directory for the write-ahead log that journals in-flight pages before sink delivery |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism simulate --tx-envelope AAA... --follow
  prism simulate --envelope AAA... --json --limit 1
```

### prism state

Inspect and repair checkpoint state without reading backend files or
Redis keys by hand.

Pick one backend:

  --state-file PATH       a state file (JSON), cursor journal (.jsonl), or
                          encrypted cursor journal (with --state-passphrase-*
                          or --state-kms-*)
  --state-redis-key KEY   a cursor journal in Redis (with --state-redis-url)
  --k8s-lease NAME        the Kubernetes Lease that holds leadership

inspect, verify and export only read. import, reset and rekey change state:
they print what they would do and need --yes to do it (--dry-run previews
without --yes). A file is backed up to <file>.backup-<time> before it is
rewritten. Stop the streams that write the state before changing it.

The runbook is docs/operations/state_recovery.md.

```text
prism state [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

#### prism state export

Write everything a backend holds as one JSON document that prism state import
reads back, into the same backend or another of the same kind (a file
journal into Redis, for instance).

An encrypted journal is exported decrypted: protect the export as you would
protect the key.

```text
prism state export [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--k8s-api-server` | string | — | Kubernetes API server URL (default the in-cluster service) |
| `--k8s-ca-file` | string | — | CA bundle of the Kubernetes API (default the in-cluster service account CA) |
| `--k8s-lease` | string | — | kubernetes backend: the name of the coordination.k8s.io Lease holding leadership |
| `--k8s-namespace` | string | — | namespace of --k8s-lease (default $POD_NAMESPACE, else the service account's namespace) |
| `--k8s-token-file` | string | — | bearer token file for the Kubernetes API (default the in-cluster service account token) |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output` | string | — | write the export to this file (mode 0600) instead of stdout |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | file backend: a state file, cursor journal or encrypted cursor journal |
| `--state-kms-key-id` | string | — | key of the encrypted state file in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | key management service of the encrypted state file: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key of the encrypted state file (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token for the GCP key of the encrypted state file |
| `--state-passphrase-env` | string | — | environment variable holding the passphrase of the encrypted state file |
| `--state-passphrase-file` | string | — | file holding the passphrase of the encrypted state file |
| `--state-redis-key` | string | — | redis backend: the Redis key holding the cursor journal, e.g. prism:cursor:events |
| `--state-redis-url` | string | — | Redis URL of the redis backend (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
prism state export --state-file ./prism.state.json -o state-backup.json
  prism state export --state-redis-key prism:cursor:events > cursors.json
```

#### prism state import

Replace what a backend holds with a document written by prism state export
("-" reads it from stdin). The export must be of the same kind as the
backend: a state file export into a state file, a journal (file or Redis)
into a journal. A Kubernetes lease cannot be imported: it is re-acquired by
the next leader.

A --state-file that does not exist yet is created in the export's format;
with --state-passphrase-* or --state-kms-* a journal is created encrypted.

```text
prism state import FILE [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--k8s-api-server` | string | — | Kubernetes API server URL (default the in-cluster service) |
| `--k8s-ca-file` | string | — | CA bundle of the Kubernetes API (default the in-cluster service account CA) |
| `--k8s-lease` | string | — | kubernetes backend: the name of the coordination.k8s.io Lease holding leadership |
| `--k8s-namespace` | string | — | namespace of --k8s-lease (default $POD_NAMESPACE, else the service account's namespace) |
| `--k8s-token-file` | string | — | bearer token file for the Kubernetes API (default the in-cluster service account token) |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--no-backup` | bool | — | do not keep a <file>.backup-<time> copy of a file before rewriting it |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | file backend: a state file, cursor journal or encrypted cursor journal |
| `--state-kms-key-id` | string | — | key of the encrypted state file in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | key management service of the encrypted state file: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key of the encrypted state file (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token for the GCP key of the encrypted state file |
| `--state-passphrase-env` | string | — | environment variable holding the passphrase of the encrypted state file |
| `--state-passphrase-file` | string | — | file holding the passphrase of the encrypted state file |
| `--state-redis-key` | string | — | redis backend: the Redis key holding the cursor journal, e.g. prism:cursor:events |
| `--state-redis-url` | string | — | Redis URL of the redis backend (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--yes` | bool | — | make the change (without it the plan is printed and nothing changes) |

```console
prism state import state-backup.json --state-file ./prism.state.json --dry-run
  prism state import cursors.json --state-redis-key prism:cursor:events --yes
```

#### prism state inspect

Show what a state backend holds

```text
prism state inspect [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | print the summary as JSON |
| `--k8s-api-server` | string | — | Kubernetes API server URL (default the in-cluster service) |
| `--k8s-ca-file` | string | — | CA bundle of the Kubernetes API (default the in-cluster service account CA) |
| `--k8s-lease` | string | — | kubernetes backend: the name of the coordination.k8s.io Lease holding leadership |
| `--k8s-namespace` | string | — | namespace of --k8s-lease (default $POD_NAMESPACE, else the service account's namespace) |
| `--k8s-token-file` | string | — | bearer token file for the Kubernetes API (default the in-cluster service account token) |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | file backend: a state file, cursor journal or encrypted cursor journal |
| `--state-kms-key-id` | string | — | key of the encrypted state file in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | key management service of the encrypted state file: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key of the encrypted state file (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token for the GCP key of the encrypted state file |
| `--state-passphrase-env` | string | — | environment variable holding the passphrase of the encrypted state file |
| `--state-passphrase-file` | string | — | file holding the passphrase of the encrypted state file |
| `--state-redis-key` | string | — | redis backend: the Redis key holding the cursor journal, e.g. prism:cursor:events |
| `--state-redis-url` | string | — | Redis URL of the redis backend (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
prism state inspect --state-file ./prism.state.json
  prism state inspect --state-redis-key prism:cursor:events --json
  prism state inspect --k8s-lease prism-leader --k8s-namespace streaming
```

#### prism state rekey

Decrypt every checkpoint of an encrypted cursor journal with the current key
(--state-passphrase-*, --state-kms-*) and seal it again under a new one
(--new-passphrase-*, --new-kms-*), replacing the file atomically. A plaintext
journal is encrypted under the new key. The backup keeps the old encryption,
so it needs the old key to be read.

```text
prism state rekey [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--k8s-api-server` | string | — | Kubernetes API server URL (default the in-cluster service) |
| `--k8s-ca-file` | string | — | CA bundle of the Kubernetes API (default the in-cluster service account CA) |
| `--k8s-lease` | string | — | kubernetes backend: the name of the coordination.k8s.io Lease holding leadership |
| `--k8s-namespace` | string | — | namespace of --k8s-lease (default $POD_NAMESPACE, else the service account's namespace) |
| `--k8s-token-file` | string | — | bearer token file for the Kubernetes API (default the in-cluster service account token) |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--new-kms-key-id` | string | — | key of the new key in the key management service (an ARN for AWS, a resource name for GCP) |
| `--new-kms-provider` | string | — | key management service of the new key: "aws" or "gcp" |
| `--new-kms-region` | string | — | region of the AWS key of the new key (default us-east-1, else $AWS_REGION) |
| `--new-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token for the GCP key of the new key |
| `--new-passphrase-env` | string | — | environment variable holding the passphrase of the new key |
| `--new-passphrase-file` | string | — | file holding the passphrase of the new key |
| `--no-backup` | bool | — | do not keep a <file>.backup-<time> copy of a file before rewriting it |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | file backend: a state file, cursor journal or encrypted cursor journal |
| `--state-kms-key-id` | string | — | key of the encrypted state file in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | key management service of the encrypted state file: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key of the encrypted state file (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token for the GCP key of the encrypted state file |
| `--state-passphrase-env` | string | — | environment variable holding the passphrase of the encrypted state file |
| `--state-passphrase-file` | string | — | file holding the passphrase of the encrypted state file |
| `--state-redis-key` | string | — | redis backend: the Redis key holding the cursor journal, e.g. prism:cursor:events |
| `--state-redis-url` | string | — | Redis URL of the redis backend (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--yes` | bool | — | make the change (without it the plan is printed and nothing changes) |

```console
prism state rekey --state-file ./cursors.jsonl \
    --state-passphrase-env OLD_PASSPHRASE --new-passphrase-env NEW_PASSPHRASE --yes
```

#### prism state reset

Remove saved positions so the affected streams start again from their
configured position (--from, or the network head):

  state file   --stream-id ID (repeatable) removes those streams; --all removes
               the file
  journal      --key KEY (repeatable) removes that key's checkpoints; --all
               empties the journal
  lease        releases the Kubernetes Lease so a standby can take over at
               once; the epoch is kept, so the old holder stays fenced

```text
prism state reset [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--all` | bool | — | reset every stream or key of the backend |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--k8s-api-server` | string | — | Kubernetes API server URL (default the in-cluster service) |
| `--k8s-ca-file` | string | — | CA bundle of the Kubernetes API (default the in-cluster service account CA) |
| `--k8s-lease` | string | — | kubernetes backend: the name of the coordination.k8s.io Lease holding leadership |
| `--k8s-namespace` | string | — | namespace of --k8s-lease (default $POD_NAMESPACE, else the service account's namespace) |
| `--k8s-token-file` | string | — | bearer token file for the Kubernetes API (default the in-cluster service account token) |
| `--key` | stringArray | — | journal key whose checkpoints to remove (repeatable) |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--no-backup` | bool | — | do not keep a <file>.backup-<time> copy of a file before rewriting it |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | file backend: a state file, cursor journal or encrypted cursor journal |
| `--state-kms-key-id` | string | — | key of the encrypted state file in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | key management service of the encrypted state file: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key of the encrypted state file (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token for the GCP key of the encrypted state file |
| `--state-passphrase-env` | string | — | environment variable holding the passphrase of the encrypted state file |
| `--state-passphrase-file` | string | — | file holding the passphrase of the encrypted state file |
| `--state-redis-key` | string | — | redis backend: the Redis key holding the cursor journal, e.g. prism:cursor:events |
| `--state-redis-url` | string | — | Redis URL of the redis backend (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stream-id` | stringArray | — | stream of a state file to reset (repeatable) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--yes` | bool | — | make the change (without it the plan is printed and nothing changes) |

```console
prism state reset --state-file ./prism.state.json --stream-id events/3f9c2a7b1d4e6f08 --dry-run
  prism state reset --state-redis-key prism:cursor:events --all --yes
  prism state reset --k8s-lease prism-leader --yes
```

#### prism state verify

Check that a state backend can be read and that what it holds is consistent.
Errors (an unreadable or unauthenticated entry, a stream without a source,
a cursor that went backwards) make the command exit 1; warnings (an expired
lease, a journal line cut short by a crash) are reported but do not.

```text
prism state verify [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | print the findings as JSON |
| `--k8s-api-server` | string | — | Kubernetes API server URL (default the in-cluster service) |
| `--k8s-ca-file` | string | — | CA bundle of the Kubernetes API (default the in-cluster service account CA) |
| `--k8s-lease` | string | — | kubernetes backend: the name of the coordination.k8s.io Lease holding leadership |
| `--k8s-namespace` | string | — | namespace of --k8s-lease (default $POD_NAMESPACE, else the service account's namespace) |
| `--k8s-token-file` | string | — | bearer token file for the Kubernetes API (default the in-cluster service account token) |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | file backend: a state file, cursor journal or encrypted cursor journal |
| `--state-kms-key-id` | string | — | key of the encrypted state file in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | key management service of the encrypted state file: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key of the encrypted state file (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token for the GCP key of the encrypted state file |
| `--state-passphrase-env` | string | — | environment variable holding the passphrase of the encrypted state file |
| `--state-passphrase-file` | string | — | file holding the passphrase of the encrypted state file |
| `--state-redis-key` | string | — | redis backend: the Redis key holding the cursor journal, e.g. prism:cursor:events |
| `--state-redis-url` | string | — | Redis URL of the redis backend (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
prism state verify --state-file ./prism.state.json
  prism state verify --state-file ./cursors.jsonl --state-passphrase-env PRISM_STATE_PASSPHRASE
```

### prism storage

Stream contract data, contract code and TTL mutations extracted from
transaction metadata.

Every record names the change type, the ledger entry type and, for contract
data, the contract and durability. State-only entries are omitted: they record
what a transaction read, not what it changed.

Contract code and TTL entries are not tied to a contract address, so --contract
omits them and shows only that contract's data. --key narrows contract data to
specific storage keys, given as base64 XDR ScVals; it likewise omits code and
TTL entries. TTL records carry liveUntilLedger, remainingTtl and a ttlWarning
flag when fewer than 1000 ledgers remain by default. Set --ttl-warning-ledgers
or the persistent/temporary overrides to change the threshold; durations such as
7d are converted using 5 seconds per ledger.

With --state-file the position reached is recorded after every page, and a
background pruner keeps that file from growing without bound. Add --resume to
start the next run where the last one stopped.

```text
prism storage [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--change` | stringSlice | — | change type to include: created, updated, removed or restored (default: all) |
| `--checkpoint` | string | `page` | when to commit the stream position to --state-file or the cursor store: "page" (after every page), "ledger" (also at every ledger boundary, so a crash replays at most the ledger in progress; see --checkpoint-batch) or "record" (after every record) |
| `--checkpoint-batch` | duration | `250ms` | with --checkpoint ledger, commit the ledgers that complete within this long of the last checkpoint together, with one flush and one state write (0 commits every ledger boundary on its own) |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--contract` | stringSlice | — | contract ID to watch; repeatable |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--entry` | stringSlice | — | entry type to include: contract_data, contract_code or ttl (default: all) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-archive-url` | string | — | alias for --archive-url |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--ha-backend` | string | — | leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set) |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-holder` | string | — | holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid) |
| `--ha-k8s-lease-name` | string | — | Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name) |
| `--ha-k8s-namespace` | string | — | Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace) |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-lease-name` | string | `prism-leader` | logical lease name/key for postgres, redis, and kubernetes HA backends |
| `--ha-pg-dsn` | string | — | PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $PRISM_PG_DSN) |
| `--ha-pg-table` | string | `prism_leases` | PostgreSQL table holding leader leases for --ha-backend postgres |
| `--ha-redis-url` | string | — | Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL) |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-headers` | bool | `true` | attach prism-* metadata headers to Kafka messages |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-schema-registry-ca` | string | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | string | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | bool | — | skip TLS certificate verification for Schema Registry |
| `--kafka-schema-registry-key` | string | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-password` | string | — | Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD) |
| `--kafka-schema-registry-token` | string | — | Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN) |
| `--kafka-schema-registry-url` | string | — | Confluent-compatible Schema Registry URL (required for avro and protobuf) |
| `--kafka-schema-registry-user` | string | — | Schema Registry HTTP Basic auth username |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--key` | stringSlice | — | contract data storage key to include, as a base64 XDR ScVal; repeatable (AAAAFA== is the instance key) |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume or archive may recover (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--sample` | float64 | — | fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables) |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kafka-format` | string | `json` | Kafka message value encoding: "json", "avro", or "protobuf" |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--skip-unknown-meta` | bool | — | skip transactions whose result meta uses an unknown future TransactionMeta version instead of failing |
| `--sse` | string | — | alias for --serve-sse |
| `--state-allow-rewind` | bool | — | accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot) |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-endpoint` | string | — | override the KMS endpoint URL |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default from AWS SDK config or us-east-1) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-ca` | string | — | path to PEM CA bundle for verifying Redis TLS certificates |
| `--state-redis-cert` | string | — | path to PEM client certificate for Redis mTLS |
| `--state-redis-cert-key` | string | — | alias for --state-redis-key-file |
| `--state-redis-cluster` | bool | — | enable Redis Cluster MOVED/ASK redirect handling |
| `--state-redis-idle-timeout` | duration | — | close pooled Redis connections idle longer than this (0 uses 5m) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-key-file` | string | — | path to PEM client private key for Redis mTLS (also --state-redis-cert-key) |
| `--state-redis-pool-size` | int | — | maximum idle Redis connections kept for reuse (0 uses 4) |
| `--state-redis-sentinel` | stringSlice | — | Redis Sentinel address(es) (host:port) for master discovery |
| `--state-redis-sentinel-master` | string | — | Redis Sentinel master name |
| `--state-redis-timeout` | duration | — | default I/O timeout for each Redis command and dial (0 uses 5s) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--ttl-warning-ledgers` | string | — | remaining TTL threshold for warnings: a ledger count or duration such as 7d (5s per ledger; 0 disables; default: 1000 ledgers) |
| `--ttl-warning-persistent` | string | — | alias for --ttl-warning-persistent-ledgers |
| `--ttl-warning-persistent-ledgers` | string | — | remaining TTL threshold for persistent entries; overrides --ttl-warning-ledgers (0 disables) |
| `--ttl-warning-temporary` | string | — | alias for --ttl-warning-temporary-ledgers |
| `--ttl-warning-temporary-ledgers` | string | — | remaining TTL threshold for temporary entries; overrides --ttl-warning-ledgers (0 disables) |
| `--until-ledger` | uint32 | — | stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound) |
| `--until-time` | string | — | stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until) |
| `--wal-dir` | string | — | directory for the write-ahead log that journals in-flight pages before sink delivery |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Follow every contract storage mutation
  prism storage --follow

  # Only one contract's persistent data, created or updated
  prism storage --contract CBGSB... --change created --change updated --follow

  # Only the contract instance entry (admin, config) of one contract
  prism storage --contract CBGSB... --key AAAAFA== --follow

  # Contract code and TTL changes, NDJSON into jq
  prism storage --entry contract_code --entry ttl --json | jq -r '.wasmHash'
```

### prism trades

Extract completed classic path-payment executions and Soroban contract events using the common swap topic layout (swap, trader, asset in, asset out; event data contains input and output amounts). Soroban amounts are emitted in raw token units because decimals are contract-specific. Classic offer-book fills outside path payments are not normalized.

```text
prism trades [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive |
| `--asset-pair` | string | — | alias for --pair |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | when to commit the stream position to --state-file or the cursor store: "page" (after every page), "ledger" (also at every ledger boundary, so a crash replays at most the ledger in progress; see --checkpoint-batch) or "record" (after every record) |
| `--checkpoint-batch` | duration | `250ms` | with --checkpoint ledger, commit the ledgers that complete within this long of the last checkpoint together, with one flush and one state write (0 commits every ledger boundary on its own) |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-archive-url` | string | — | alias for --archive-url |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--ha-backend` | string | — | leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set) |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-holder` | string | — | holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid) |
| `--ha-k8s-lease-name` | string | — | Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name) |
| `--ha-k8s-namespace` | string | — | Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace) |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-lease-name` | string | `prism-leader` | logical lease name/key for postgres, redis, and kubernetes HA backends |
| `--ha-pg-dsn` | string | — | PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $PRISM_PG_DSN) |
| `--ha-pg-table` | string | `prism_leases` | PostgreSQL table holding leader leases for --ha-backend postgres |
| `--ha-redis-url` | string | — | Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL) |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-headers` | bool | `true` | attach prism-* metadata headers to Kafka messages |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-schema-registry-ca` | string | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | string | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | bool | — | skip TLS certificate verification for Schema Registry |
| `--kafka-schema-registry-key` | string | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-password` | string | — | Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD) |
| `--kafka-schema-registry-token` | string | — | Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN) |
| `--kafka-schema-registry-url` | string | — | Confluent-compatible Schema Registry URL (required for avro and protobuf) |
| `--kafka-schema-registry-user` | string | — | Schema Registry HTTP Basic auth username |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume or archive may recover (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--pair` | string | — | asset pair filter in ASSET/ASSET form |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--sample` | float64 | — | fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables) |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kafka-format` | string | `json` | Kafka message value encoding: "json", "avro", or "protobuf" |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-allow-rewind` | bool | — | accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot) |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-endpoint` | string | — | override the KMS endpoint URL |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default from AWS SDK config or us-east-1) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-ca` | string | — | path to PEM CA bundle for verifying Redis TLS certificates |
| `--state-redis-cert` | string | — | path to PEM client certificate for Redis mTLS |
| `--state-redis-cert-key` | string | — | alias for --state-redis-key-file |
| `--state-redis-cluster` | bool | — | enable Redis Cluster MOVED/ASK redirect handling |
| `--state-redis-idle-timeout` | duration | — | close pooled Redis connections idle longer than this (0 uses 5m) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-key-file` | string | — | path to PEM client private key for Redis mTLS (also --state-redis-cert-key) |
| `--state-redis-pool-size` | int | — | maximum idle Redis connections kept for reuse (0 uses 4) |
| `--state-redis-sentinel` | stringSlice | — | Redis Sentinel address(es) (host:port) for master discovery |
| `--state-redis-sentinel-master` | string | — | Redis Sentinel master name |
| `--state-redis-timeout` | duration | — | default I/O timeout for each Redis command and dial (0 uses 5s) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--until-ledger` | uint32 | — | stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound) |
| `--until-time` | string | — | stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until) |
| `--wal-dir` | string | — | directory for the write-ahead log that journals in-flight pages before sink delivery |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism trades --pair XLM/USDC --follow
  prism trades --from 1234567 --json
```

### prism transactions

Stream transactions as ledgers close.

Every transaction is classified as it arrives: the record carries a decoded
status, the account that actually paid the fee, and, for a fee-bump wrapper,
the wrapper and inner transaction details side by side. A failed transaction
also carries its decoded reason, naming the failing operation when the result
identifies one.

--status narrows the stream to successes, failures or both. --trapped narrows
it to Soroban invocations whose contract execution trapped or panicked, which
is a distinct outcome from a malformed invocation or an exceeded resource
limit. --fee-bump keeps only fee-bump wrappers, and --fee-account keeps only
transactions whose fee was paid by a given account, including when the payer
is a muxed address.

Filtering happens after each page is fetched, so the cursor still advances
across suppressed records: a filtered stream is a view of the transaction
stream, not a second stream that could skip history.

With --pg-dsn the position is committed to PostgreSQL as the stream advances,
so an interrupted run resumes where it stopped.

With --state-file the position reached is recorded after every page, and a
background pruner keeps that file from growing without bound. Add --resume to
start the next run where the last one stopped.

```text
prism transactions [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | when to commit the stream position to --state-file or the cursor store: "page" (after every page), "ledger" (also at every ledger boundary, so a crash replays at most the ledger in progress; see --checkpoint-batch) or "record" (after every record) |
| `--checkpoint-batch` | duration | `250ms` | with --checkpoint ledger, commit the ledgers that complete within this long of the last checkpoint together, with one flush and one state write (0 commits every ledger boundary on its own) |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--detect-conflicts` | bool | — | annotate Soroban transactions with same-ledger read/write footprint conflicts |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--fee-account` | stringSlice | — | only emit transactions whose fee was paid by this account; G or M address, repeatable |
| `--fee-bump` | bool | — | only emit transactions wrapped in a fee-bump envelope |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-archive-url` | string | — | alias for --archive-url |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--ha-backend` | string | — | leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set) |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-holder` | string | — | holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid) |
| `--ha-k8s-lease-name` | string | — | Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name) |
| `--ha-k8s-namespace` | string | — | Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace) |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-lease-name` | string | `prism-leader` | logical lease name/key for postgres, redis, and kubernetes HA backends |
| `--ha-pg-dsn` | string | — | PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $PRISM_PG_DSN) |
| `--ha-pg-table` | string | `prism_leases` | PostgreSQL table holding leader leases for --ha-backend postgres |
| `--ha-redis-url` | string | — | Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL) |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-headers` | bool | `true` | attach prism-* metadata headers to Kafka messages |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-schema-registry-ca` | string | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | string | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | bool | — | skip TLS certificate verification for Schema Registry |
| `--kafka-schema-registry-key` | string | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-password` | string | — | Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD) |
| `--kafka-schema-registry-token` | string | — | Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN) |
| `--kafka-schema-registry-url` | string | — | Confluent-compatible Schema Registry URL (required for avro and protobuf) |
| `--kafka-schema-registry-user` | string | — | Schema Registry HTTP Basic auth username |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume or archive may recover (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--memo` | string | — | include transactions whose sanitized text memo starts with this text |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--sample` | float64 | — | fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables) |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kafka-format` | string | `json` | Kafka message value encoding: "json", "avro", or "protobuf" |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-allow-rewind` | bool | — | accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot) |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-endpoint` | string | — | override the KMS endpoint URL |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default from AWS SDK config or us-east-1) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-ca` | string | — | path to PEM CA bundle for verifying Redis TLS certificates |
| `--state-redis-cert` | string | — | path to PEM client certificate for Redis mTLS |
| `--state-redis-cert-key` | string | — | alias for --state-redis-key-file |
| `--state-redis-cluster` | bool | — | enable Redis Cluster MOVED/ASK redirect handling |
| `--state-redis-idle-timeout` | duration | — | close pooled Redis connections idle longer than this (0 uses 5m) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-key-file` | string | — | path to PEM client private key for Redis mTLS (also --state-redis-cert-key) |
| `--state-redis-pool-size` | int | — | maximum idle Redis connections kept for reuse (0 uses 4) |
| `--state-redis-sentinel` | stringSlice | — | Redis Sentinel address(es) (host:port) for master discovery |
| `--state-redis-sentinel-master` | string | — | Redis Sentinel master name |
| `--state-redis-timeout` | duration | — | default I/O timeout for each Redis command and dial (0 uses 5s) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status` | stringSlice | — | only emit transactions with this status: success or failed (repeatable; default: all) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--trapped` | bool | — | only emit Soroban transactions whose contract execution trapped or panicked |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--until-ledger` | uint32 | — | stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound) |
| `--until-time` | string | — | stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until) |
| `--wal-dir` | string | — | directory for the write-ahead log that journals in-flight pages before sink delivery |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Follow every transaction
  prism transactions --follow

  # Only failures, with the decoded reason
  prism transactions --status failed --follow

  # Soroban contract executions that trapped or panicked
  prism transactions --trapped --json | jq -r '.failure.operation'

  # Fee-bump wrappers, showing who paid
  prism transactions --fee-bump --json | jq -r '.feeAccount'

  # Transactions a particular account paid the fee for
  prism transactions --fee-account GBGSB... --follow
```

### prism tx

Fetch a transaction by hash and render it through the lens explain path.

The envelope and result are paired, so the output names which operation
failed and why — the same explanation `lens explain --result` produces,
without the copy-and-paste.

```text
prism tx <hash> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--fail-on-error` | bool | — | exit with a non-zero status when the transaction failed |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit the summary as JSON |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--verbose` | bool | — | include the underlying XDR result-code constants |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
prism tx 3389e9f0a1b2c3...
  prism tx 3389e9f0a1b2c3... --json | jq -r '.headline'
  prism tx 3389e9f0a1b2c3... --fail-on-error
```

### prism version

Print the prism version and build metadata

```text
prism version [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | print build metadata as JSON |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

### prism wasm

Stream WASM uploads and contract creations by decoding transaction
envelopes.

Soroban emits no system event for deployment, so these records come from the
InvokeHostFunction operation itself. Contract IDs are derived from the network
passphrase; use --network-passphrase when streaming a network other than
testnet.

Failed transactions are skipped unless --include-failed is set.

With --state-file the position reached is recorded after every page, and a
background pruner keeps that file from growing without bound. Add --resume to
start the next run where the last one stopped.

To inspect one deployed contract instead of streaming, use the subcommands:
"dump" saves its verified bytecode and "disasm" summarises the module.

```text
prism wasm [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--alert-pagerduty-endpoint` | string | — | override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue) |
| `--alert-pagerduty-routing-key` | string | — | PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file) |
| `--alert-pagerduty-routing-key-file` | string | — | read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line) |
| `--alert-rule` | stringArray | — | alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...) |
| `--alert-telegram-chat-id` | string | — | Telegram chat or channel ID for alert dispatch |
| `--alert-telegram-endpoint` | string | — | override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage) |
| `--alert-telegram-token` | string | — | Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file) |
| `--alert-telegram-token-file` | string | — | read the value of --alert-telegram-token from this file (keeps the secret off the command line) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--archive-url` | string | — | base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | when to commit the stream position to --state-file or the cursor store: "page" (after every page), "ledger" (also at every ledger boundary, so a crash replays at most the ledger in progress; see --checkpoint-batch) or "record" (after every record) |
| `--checkpoint-batch` | duration | `250ms` | with --checkpoint ledger, commit the ledgers that complete within this long of the last checkpoint together, with one flush and one state write (0 commits every ledger boundary on its own) |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-tls` | bool | — | Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://) |
| `--clickhouse-tls-ca` | string | — | PEM CA bundle used to verify the ClickHouse TLS certificate |
| `--clickhouse-tls-cert` | string | — | PEM client certificate for ClickHouse mTLS |
| `--clickhouse-tls-insecure-skip-verify` | bool | — | Skip ClickHouse TLS certificate verification (testing only) |
| `--clickhouse-tls-key` | string | — | PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert) |
| `--clickhouse-tls-server-name` | string | — | Override the SNI/verification host name for ClickHouse TLS |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-path-style` | bool | `true` | use path-style S3 addressing instead of virtual-hosted style |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default from AWS SDK config or us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-archive-url` | string | — | alias for --archive-url |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--ha-backend` | string | — | leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set) |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-holder` | string | — | holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid) |
| `--ha-k8s-lease-name` | string | — | Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name) |
| `--ha-k8s-namespace` | string | — | Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace) |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-lease-name` | string | `prism-leader` | logical lease name/key for postgres, redis, and kubernetes HA backends |
| `--ha-pg-dsn` | string | — | PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $PRISM_PG_DSN) |
| `--ha-pg-table` | string | `prism_leases` | PostgreSQL table holding leader leases for --ha-backend postgres |
| `--ha-redis-url` | string | — | Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL) |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--include-failed` | bool | — | include uploads and creations from failed transactions |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-headers` | bool | `true` | attach prism-* metadata headers to Kafka messages |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-schema-registry-ca` | string | — | CA certificate PEM file for Schema Registry TLS |
| `--kafka-schema-registry-cert` | string | — | client certificate PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-insecure` | bool | — | skip TLS certificate verification for Schema Registry |
| `--kafka-schema-registry-key` | string | — | client private key PEM file for Schema Registry mTLS |
| `--kafka-schema-registry-password` | string | — | Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD) |
| `--kafka-schema-registry-token` | string | — | Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN) |
| `--kafka-schema-registry-url` | string | — | Confluent-compatible Schema Registry URL (required for avro and protobuf) |
| `--kafka-schema-registry-user` | string | — | Schema Registry HTTP Basic auth username |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume or archive may recover (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--network-passphrase` | string | `Test SDF Network ; September 2015` | network passphrase used to derive contract IDs |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--pubsub-ordering` | string | `contract` | Pub/Sub message ordering key mode: contract or none |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--sample` | float64 | — | fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables) |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-azure-client-id` | string | — | Entra ID client ID for service principal authentication |
| `--sink-azure-client-secret` | string | — | Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret) |
| `--sink-azure-client-secret-file` | string | — | read the value of --sink-azure-client-secret from this file (keeps the secret off the command line) |
| `--sink-azure-connection-string` | string | — | Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env) |
| `--sink-azure-connection-string-file` | string | — | read the value of --sink-azure-connection-string from this file (keeps the secret off the command line) |
| `--sink-azure-event-hub` | string | — | Azure Event Hub name to publish records to |
| `--sink-azure-event-hub-batch-size` | int | `50` | maximum records per Azure Event Hubs batch |
| `--sink-azure-event-hub-initial-backoff` | duration | `200ms` | initial Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-backoff` | duration | `5s` | maximum Azure Event Hubs retry backoff |
| `--sink-azure-event-hub-max-retries` | int | `3` | retries for transient Azure Event Hubs failures |
| `--sink-azure-event-hub-timeout` | duration | `30s` | timeout for one Azure Event Hubs send attempt |
| `--sink-azure-flush-interval` | duration | `250ms` | flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) |
| `--sink-azure-managed-identity` | bool | — | authenticate with an Azure managed identity instead of the default credential chain |
| `--sink-azure-managed-identity-client-id` | string | — | client ID of a user-assigned Azure managed identity |
| `--sink-azure-namespace` | string | — | Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net |
| `--sink-azure-servicebus-batch-size` | int | `50` | maximum records per Azure Service Bus batch |
| `--sink-azure-servicebus-initial-backoff` | duration | `200ms` | initial Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-backoff` | duration | `5s` | maximum Azure Service Bus retry backoff |
| `--sink-azure-servicebus-max-retries` | int | `3` | retries for transient Azure Service Bus failures |
| `--sink-azure-servicebus-queue` | string | — | Azure Service Bus queue name to publish records to |
| `--sink-azure-servicebus-timeout` | duration | `30s` | timeout for one Azure Service Bus send attempt |
| `--sink-azure-servicebus-topic` | string | — | Azure Service Bus topic name to publish records to |
| `--sink-azure-tenant-id` | string | — | Entra ID tenant ID for service principal authentication |
| `--sink-breaker-cooldown` | duration | `30s` | how long an open circuit breaker rejects deliveries before it lets one probe through |
| `--sink-breaker-threshold` | int | `5` | consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-max-response-bytes` | int64 | `16777216` | maximum Elasticsearch bulk response size in bytes |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-exec` | string | — | also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md) |
| `--sink-exec-ack` | bool | — | wait for --sink-exec to write one line to its stdout per record before counting the record delivered |
| `--sink-exec-arg` | stringArray | — | argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order) |
| `--sink-exec-backoff` | duration | `200ms` | wait before the first --sink-exec restart; doubles for each consecutive restart |
| `--sink-exec-dir` | string | — | working directory for --sink-exec (default prism's) |
| `--sink-exec-env` | stringArray | — | KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable) |
| `--sink-exec-inherit-env` | bool | — | pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables) |
| `--sink-exec-max-backoff` | duration | `30s` | longest wait between --sink-exec restarts |
| `--sink-exec-max-restarts` | int | `5` | consecutive --sink-exec restarts before the stream stops (-1 restarts without limit) |
| `--sink-exec-restart` | string | `on-failure` | when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always" |
| `--sink-exec-shutdown-timeout` | duration | `10s` | how long --sink-exec may take to exit after end of input before it is killed |
| `--sink-exec-timeout` | duration | `30s` | how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely) |
| `--sink-failure-dlq` | string | — | file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay |
| `--sink-failure-policy` | string | `fail-fast` | what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-kafka-format` | string | `json` | Kafka message value encoding: "json", "avro", or "protobuf" |
| `--sink-kinesis-batch-size` | int | `500` | records per Kinesis PutRecords API call (1-500) |
| `--sink-kinesis-endpoint` | string | — | override Amazon Kinesis endpoint URL |
| `--sink-kinesis-flush-interval` | duration | `250ms` | flush a partial Kinesis batch after this interval (0 disables the timer) |
| `--sink-kinesis-max-retries` | int | `3` | max retries for per-record Kinesis PutRecords partial failures |
| `--sink-kinesis-partition-by` | string | `contract` | Kinesis PartitionKey strategy: "contract", "tx", or "record" |
| `--sink-kinesis-stream` | string | — | Amazon Kinesis Data Stream name or ARN |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-redis-auto-id` | bool | — | let Redis assign * stream IDs instead of idempotent IDs derived from record ID |
| `--sink-redis-batch-size` | int | `100` | records per pipelined Redis XADD batch |
| `--sink-redis-flush-interval` | duration | `250ms` | flush a partial Redis Streams batch after this interval (0 disables the timer) |
| `--sink-redis-maxlen` | int64 | — | approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming) |
| `--sink-redis-stream` | string | — | Redis Stream key for XADD output (requires --sink-redis-url) |
| `--sink-redis-url` | string | — | Redis URL for Redis Streams output (redis:// or rediss://) |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqlite` | string | — | also write records to this embedded SQLite database (pure Go, no CGO) |
| `--sink-sqlite-batch-size` | int | `100` | records per SQLite write transaction |
| `--sink-sqlite-flush-interval` | duration | `2s` | flush a partial SQLite batch after this interval |
| `--sink-sqlite-flush-timeout` | duration | `30s` | timeout for one SQLite write transaction |
| `--sink-sqlite-retention-max-age` | duration | — | delete SQLite records older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | int64 | — | keep at most this many newest SQLite records (0 keeps all) |
| `--sink-sqlite-table` | string | `prism_records` | SQLite destination table |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-allow-rewind` | bool | — | accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot) |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-endpoint` | string | — | override the KMS endpoint URL |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default from AWS SDK config or us-east-1) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-ca` | string | — | path to PEM CA bundle for verifying Redis TLS certificates |
| `--state-redis-cert` | string | — | path to PEM client certificate for Redis mTLS |
| `--state-redis-cert-key` | string | — | alias for --state-redis-key-file |
| `--state-redis-cluster` | bool | — | enable Redis Cluster MOVED/ASK redirect handling |
| `--state-redis-idle-timeout` | duration | — | close pooled Redis connections idle longer than this (0 uses 5m) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-key-file` | string | — | path to PEM client private key for Redis mTLS (also --state-redis-cert-key) |
| `--state-redis-pool-size` | int | — | maximum idle Redis connections kept for reuse (0 uses 4) |
| `--state-redis-sentinel` | stringSlice | — | Redis Sentinel address(es) (host:port) for master discovery |
| `--state-redis-sentinel-master` | string | — | Redis Sentinel master name |
| `--state-redis-timeout` | duration | — | default I/O timeout for each Redis command and dial (0 uses 5s) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors) |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--timescale-batch-size` | int | `500` | rows per TimescaleDB COPY transaction |
| `--timescale-cursor-key` | string | — | cursor key for transactional TimescaleDB state (default the stream state key) |
| `--timescale-cursor-table` | string | `prism_cursors` | table holding transactional TimescaleDB cursor rows |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--timescale-flush-interval` | duration | `2s` | flush a partial TimescaleDB batch after this interval |
| `--timescale-table` | string | `prism_records` | PostgreSQL/TimescaleDB destination table (optionally schema.table) |
| `--timescale-transactional-cursor` | bool | — | commit each TimescaleDB page and its stream cursor in one transaction (opt-in) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--until-ledger` | uint32 | — | stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound) |
| `--until-time` | string | — | stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until) |
| `--wal-dir` | string | — | directory for the write-ahead log that journals in-flight pages before sink delivery |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-initial-backoff` | duration | `100ms` | initial webhook retry backoff (doubles per attempt) |
| `--webhook-max-backoff` | duration | `5s` | maximum webhook retry backoff |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-request-timeout` | duration | `10s` | timeout for a single webhook HTTP request |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Follow deployments and uploads on testnet
  prism wasm --follow

  # Mainnet, including attempts that failed
  prism wasm --follow --include-failed \
    --network-passphrase "Public Global Stellar Network ; September 2015"

  # Just the JSON stream
  prism wasm --follow --json | jq -r 'select(.action=="create") | .contract'

  # Save a deployed contract's verified bytecode
  prism wasm dump CBGSB... --output contract.wasm

  # Summarise its sections, imports, exports and memory limits
  prism wasm disasm CBGSB...
```

#### prism wasm disasm

Fetch a contract's bytecode and print its structure: the section table,
function types, host imports, exports, tables and memory page limits.

This is a structural disassembly, not a decompiler: it reports what the module
declares rather than instruction-level code, which is enough to see what a
contract imports from the host environment and how much memory it asks for.

```text
prism wasm disasm <contract-id> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
prism wasm disasm CBGSB...
```

#### prism wasm dump

Fetch the WASM module the contract instance points at and save it to a
file, so it can be audited, decompiled or re-hashed offline.

The lookup is two RPC calls: the contract instance names the WASM hash, and the
code entry carries the bytecode. The SHA-256 of the bytecode must equal that
hash; on any mismatch nothing is written and the command fails.

```text
prism wasm dump <contract-id> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--grpc-queue-size` | int | — | per-subscriber buffer size (0 uses default) |
| `--grpc-slow-client` | string | `disconnect` | policy for slow gRPC client: drop or disconnect |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--highlight` | string | — | alias for --highlight-regex |
| `--highlight-regex` | string | — | highlight terminal text matching this regular expression |
| `--insecure-allow-plaintext` | bool | — | allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry) |
| `--otel-metrics` | bool | `true` | export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output` | string | — | file to write the verified bytecode to (required) |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-max-lag` | uint32 | `10` | maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing |
| `--rpc-srv` | string | — | DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool) |
| `--rpc-srv-refresh` | duration | `5m0s` | interval for re-resolving --rpc-srv DNS SRV records (default 5m) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--rules` | string | — | load dynamic event alert rules from a YAML file |
| `--serve-allowed-origins` | stringSlice | — | allowed Origin headers for served SSE and WebSocket endpoints |
| `--serve-auth-token` | string | — | require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file) |
| `--serve-auth-token-file` | string | — | path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE) |
| `--serve-client-buffer` | int | `64` | per-client SSE/WebSocket live queue depth |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-grpc-keepalive-time` | duration | `2m0s` | gRPC server keepalive ping interval |
| `--serve-grpc-keepalive-timeout` | duration | `20s` | gRPC server keepalive ping acknowledgement timeout |
| `--serve-grpc-max-conn-age` | duration | `30m0s` | maximum age of a gRPC connection before graceful close |
| `--serve-grpc-max-conn-idle` | duration | `5m0s` | maximum idle time before closing a gRPC connection |
| `--serve-grpc-max-recv-bytes` | int | `4194304` | maximum gRPC receive message size in bytes |
| `--serve-grpc-max-send-bytes` | int | `16777216` | maximum gRPC send message size in bytes |
| `--serve-grpc-max-streams` | uint32 | `128` | maximum concurrent gRPC streams per connection |
| `--serve-grpc-reflection` | bool | — | enable gRPC server reflection (for grpcurl/debugging) |
| `--serve-history` | int | `1024` | number of recent records retained for SSE/WebSocket replay |
| `--serve-jwks-url` | string | — | JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL) |
| `--serve-jwt-audience` | string | — | expected JWT audience (aud) claim |
| `--serve-jwt-issuer` | string | — | expected JWT issuer (iss) claim |
| `--serve-max-clients` | int | `1024` | maximum concurrent SSE/WebSocket subscribers (0 disables the cap) |
| `--serve-reflection` | string | — | enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable) |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--serve-token-file` | string | — | path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE) |
| `--serve-token-scope` | string | `*` | scope for minted browser URL tokens (sse, ws, or *) |
| `--serve-token-ttl` | duration | `15m0s` | lifetime for minted browser URL tokens |
| `--serve-ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--sse` | string | — | alias for --serve-sse |
| `--strict-protocol` | bool | — | exit with an error before streaming if the RPC reports a protocol version newer than the supported range |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | alias for --serve-ws |

```console
prism wasm dump CBGSB... --output contract.wasm
  prism wasm dump CBGSB... -o contract.wasm
```
<!-- END GENERATED COMMANDS -->
