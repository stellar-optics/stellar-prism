## prism doctor

Inspect RPC connectivity, configured sinks, state permissions and system limits

### Synopsis

doctor runs diagnostic health checks against Soroban RPC nodes, configured sinks,
state directories, and system file descriptor limits to verify operational readiness.

It exits 0 if all required checks pass, or 1 if any critical checks fail.

```
prism doctor [flags]
```

### Examples

```
  # Test default or environment configuration
  prism doctor

  # Test against a specific RPC URL and testnet
  prism doctor --rpc-url https://soroban-testnet.stellar.org --network testnet

  # Test specific config file and sinks
  prism doctor --config /path/to/.prism.yaml
  prism doctor --timescale-dsn "$DATABASE_URL" --state-file .prism.state
```

### Options

```
      --cloud-bucket string         S3 or GCS cloud storage bucket to test
      --cloud-url string            custom cloud storage endpoint URL
  -h, --help                        help for doctor
      --kafka-brokers strings       Kafka broker addresses (host:port) to test connectivity
      --kafka-topic string          Kafka topic for sink connectivity
      --pg-dsn string               alias for --timescale-dsn (also @/path/to/file or --pg-dsn-file)
      --pg-dsn-file string          read the value of --pg-dsn from this file (keeps the secret off the command line)
      --sink-es-url string          Elasticsearch or OpenSearch endpoint to test connectivity
      --state-file string           state directory or file path to check permissions and locking (default ".prism.state")
      --timescale-dsn string        PostgreSQL/TimescaleDB connection string to test connectivity (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file)
      --timescale-dsn-file string   read the value of --timescale-dsn from this file (keeps the secret off the command line)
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

