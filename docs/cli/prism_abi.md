## prism abi

Resolve a contract's on-chain ABI spec

### Synopsis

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

```
prism abi <contract-id> [flags]
```

### Examples

```
  # List everything the contract exposes
  prism abi CBGSB...

  # Show one function and decode its arguments
  prism abi CBGSB... --function transfer \
    --arg AAAAAwAAAAc= --arg AAAAAwAAAAo=

  # Read a local build artifact without touching RPC
  prism abi CBGSB... --spec ./target/wasm32-unknown-unknown/release/c.wasm
```

### Options

```
      --arg stringArray           base64 ScVal argument to decode; repeatable and requires --function
      --function string           show only this function and decode any --arg values against it
  -h, --help                      help for abi
      --spec string               read the contract spec from a local .wasm or .json file instead of RPC
      --spec-cache-dir string     directory to cache parsed contract specs on disk (empty disables disk cache) (default "~/.cache/prism/specs")
      --spec-cache-ttl duration   TTL for cached contract specs (default: 24h) (default 24h0m0s)
```

### Options inherited from parent commands

```
      --color string                            when to colourise output: "auto", "always" or "never" (default "auto")
      --config string                           explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md
      --dry-run                                 validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming
      --grpc-queue-size int                     per-subscriber buffer size (0 uses default)
      --grpc-slow-client string                 policy for slow gRPC client: drop or disconnect (default "disconnect")
  -H, --header stringArray                      custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS)
      --highlight string                        alias for --highlight-regex
      --highlight-regex string                  highlight terminal text matching this regular expression
      --insecure-allow-plaintext                allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS)
      --insecure-skip-network-check             skip RPC network passphrase validation
      --metrics-port int                        serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence)
      --network string                          expected Stellar network: testnet, mainnet, futurenet, or standalone (default "testnet")
      --otel-endpoint string                    OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry)
      --otel-metrics                            export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set (default true)
      --otel-sample-rate float                  fraction of traces to sample, between 0 and 1 (default 1)
      --pprof-port int                          serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables)
      --rpc-max-lag uint32                      maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing (default 10)
      --rpc-srv string                          DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool)
      --rpc-srv-refresh duration                interval for re-resolving --rpc-srv DNS SRV records (default 5m) (default 5m0s)
      --rpc-timeout duration                    timeout for a single RPC call (default 30s)
      --rpc-url stringArray                     Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org)
      --rules string                            load dynamic event alert rules from a YAML file
      --serve-allowed-origins strings           allowed Origin headers for served SSE and WebSocket endpoints
      --serve-auth-token string                 require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file)
      --serve-auth-token-file string            path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE)
      --serve-client-buffer int                 per-client SSE/WebSocket live queue depth (default 64)
      --serve-grpc string                       serve gRPC PrismStream at this listen address
      --serve-grpc-keepalive-time duration      gRPC server keepalive ping interval (default 2m0s)
      --serve-grpc-keepalive-timeout duration   gRPC server keepalive ping acknowledgement timeout (default 20s)
      --serve-grpc-max-conn-age duration        maximum age of a gRPC connection before graceful close (default 30m0s)
      --serve-grpc-max-conn-idle duration       maximum idle time before closing a gRPC connection (default 5m0s)
      --serve-grpc-max-recv-bytes int           maximum gRPC receive message size in bytes (default 4194304)
      --serve-grpc-max-send-bytes int           maximum gRPC send message size in bytes (default 16777216)
      --serve-grpc-max-streams uint32           maximum concurrent gRPC streams per connection (default 128)
      --serve-grpc-reflection                   enable gRPC server reflection (for grpcurl/debugging)
      --serve-history int                       number of recent records retained for SSE/WebSocket replay (default 1024)
      --serve-jwks-url string                   JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL)
      --serve-jwt-audience string               expected JWT audience (aud) claim
      --serve-jwt-issuer string                 expected JWT issuer (iss) claim
      --serve-max-clients int                   maximum concurrent SSE/WebSocket subscribers (0 disables the cap) (default 1024)
      --serve-reflection string                 enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable)
      --serve-sse string                        broadcast SSE at this listen address (/events); retains 1024 records for replay
      --serve-token-file string                 path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE)
      --serve-token-scope string                scope for minted browser URL tokens (sse, ws, or *) (default "*")
      --serve-token-ttl duration                lifetime for minted browser URL tokens (default 15m0s)
      --serve-ws string                         broadcast WebSocket events at this listen address (/events or /ws)
      --sse string                              alias for --serve-sse
      --strict-protocol                         exit with an error before streaming if the RPC reports a protocol version newer than the supported range
      --tls-auto-reload                         dynamically reload TLS certificate on file change
      --tls-cert string                         path to TLS certificate file (PEM)
      --tls-client-ca string                    require and verify client certificates signed by this CA (PEM); enables mTLS
      --tls-key string                          path to TLS private key file (PEM)
      --wire-log string                         write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr)
      --wire-log-max-body int                   maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture)
      --ws string                               alias for --serve-ws
```

### SEE ALSO

* [prism](prism.md)	 - Tail, filter and decode live Stellar and Soroban data
* [prism abi diff](prism_abi_diff.md)	 - Compare two contract ABIs and classify breaking changes
* [prism abi encode](prism_abi_encode.md)	 - Encode human-readable arguments as base64 ScVals
* [prism abi inspect](prism_abi_inspect.md)	 - Inspect a contract ABI as markdown or JSON

