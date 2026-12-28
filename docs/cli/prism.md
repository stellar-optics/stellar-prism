## prism

Tail, filter and decode live Stellar and Soroban data

### Synopsis

prism streams Stellar and Soroban data from RPC and decodes it as it arrives.

It follows contract events and ledger closes the way tail -f follows a file,
reconnecting through dropped connections without losing or repeating records,
and emitting NDJSON so a stream pipes straight into jq.

XDR is decoded and rendered by stellar-xdr-lens, so values look exactly as
they do under `lens decode`.

For a one-shot look at events with contract-spec-decoded parameters, the
official `stellar events` command does that better. prism is for watching.

Pass --wire-log <file> to record the raw RPC exchanges for debugging. The
Authorization header, cookies and credential-bearing query values are
redacted before anything is written.

```
prism [flags]
```

### Examples

```
  # Follow a contract's events as they happen
  prism events --contract CBGSB... --follow

  # Pipe a live stream into jq
  prism events --contract CBGSB... --follow --json | jq -r '.value.value.U32'

  # Backfill from a ledger, then keep following
  prism events --contract CBGSB... --from 1234567 --follow

  # Record the stream cursor in PostgreSQL instead of the state file
  prism events --contract CBGSB... --follow --pg-dsn "$DATABASE_URL"

  # Archive a backfill as columnar Parquet parts
  prism transactions --from 1234567 --limit 100000 --parquet-dir ./txs

  # Explain a transaction, through the lens explain path
  prism tx 3389e9f0...
```

### Options

```
      --color string                            when to colourise output: "auto", "always" or "never" (default "auto")
      --config string                           explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md
      --dry-run                                 validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming
      --grpc-queue-size int                     per-subscriber buffer size (0 uses default)
      --grpc-slow-client string                 policy for slow gRPC client: drop or disconnect (default "disconnect")
  -H, --header stringArray                      custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS)
  -h, --help                                    help for prism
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

* [prism abi](prism_abi.md)	 - Resolve a contract's on-chain ABI spec
* [prism aggregate](prism_aggregate.md)	 - Aggregate events over time windows
* [prism audit](prism_audit.md)	 - Verify NDJSON stream integrity
* [prism audit-verify](prism_audit-verify.md)	 - Verify a tamper-evident audit trail
* [prism benchmark](prism_benchmark.md)	 - Measure end-to-end ingestion and sink throughput
* [prism completion](prism_completion.md)	 - Generate a shell autocompletion script
* [prism config](prism_config.md)	 - Show or validate the resolved prism configuration
* [prism contracts](prism_contracts.md)	 - Stream watched contract upgrades and state maintenance
* [prism diff](prism_diff.md)	 - Diff transactions or follow contract storage changes
* [prism dlq](prism_dlq.md)	 - Replay dead-lettered records from a DLQ file or directory
* [prism doctor](prism_doctor.md)	 - Inspect RPC connectivity, configured sinks, state permissions and system limits
* [prism events](prism_events.md)	 - Stream Soroban contract events
* [prism fee-stats](prism_fee-stats.md)	 - Stream Stellar ledger fee metrics
* [prism gendocs](prism_gendocs.md)	 - Generate man pages or Markdown command reference
* [prism generate-types](prism_generate-types.md)	 - Generate typed Go structs from contract WASM event specs
* [prism health](prism_health.md)	 - Check RPC health and ledger latency
* [prism ledgers](prism_ledgers.md)	 - Stream ledger close metadata
* [prism operations](prism_operations.md)	 - Stream individual transaction operations
* [prism replay](prism_replay.md)	 - Stream historical ledgers from Stellar history archive buckets
* [prism rewind](prism_rewind.md)	 - Rewind a state file so a stream can replay records
* [prism serve](prism_serve.md)	 - Broadcast live contract events over SSE or WebSocket
* [prism simulate](prism_simulate.md)	 - Continuously simulate a transaction template
* [prism state](prism_state.md)	 - Inspect, verify, export, import, reset or rekey checkpoint state
* [prism storage](prism_storage.md)	 - Stream contract storage changes
* [prism trades](prism_trades.md)	 - Stream Stellar path payments and Soroban swap events
* [prism transactions](prism_transactions.md)	 - Stream transactions, optionally filtered by status or envelope
* [prism tx](prism_tx.md)	 - Fetch a transaction and explain it in plain English
* [prism version](prism_version.md)	 - Print the prism version and build metadata
* [prism wasm](prism_wasm.md)	 - Stream WASM uploads and contract deployments

