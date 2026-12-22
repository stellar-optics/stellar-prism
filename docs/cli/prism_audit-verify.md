## prism audit-verify

Verify a tamper-evident audit trail

### Synopsis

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

```
prism audit-verify [file|--] [flags]
```

### Options

```
      --file string         path to the audit trail to verify (defaults to stdin)
  -h, --help                help for audit-verify
      --print-public-key    print the PEM public key the trail is signed with
      --public-key string   path to a PEM public key the trail must be signed with
```

### Options inherited from parent commands

```
      --color string                    when to colourise output: "auto", "always" or "never" (default "auto")
      --config string                   explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md
      --dry-run                         validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming
      --grpc-queue-size int             per-subscriber buffer size (0 uses default)
      --grpc-slow-client string         policy for slow gRPC client: drop or disconnect (default "disconnect")
  -H, --header stringArray              custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS)
      --highlight string                alias for --highlight-regex
      --highlight-regex string          highlight terminal text matching this regular expression
      --insecure-skip-network-check     skip RPC network passphrase validation
      --metrics-port int                serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence)
      --network string                  expected Stellar network: testnet, mainnet, futurenet, or standalone (default "testnet")
      --otel-endpoint string            OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry)
      --otel-metrics                    export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set (default true)
      --otel-sample-rate float          fraction of traces to sample, between 0 and 1 (default 1)
      --pprof-port int                  serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables)
      --rpc-max-lag uint32              maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing (default 10)
      --rpc-srv string                  DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool)
      --rpc-srv-refresh duration        interval for re-resolving --rpc-srv DNS SRV records (default 5m) (default 5m0s)
      --rpc-timeout duration            timeout for a single RPC call (default 30s)
      --rpc-url stringArray             Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org)
      --rules string                    load dynamic event alert rules from a YAML file
      --serve-allowed-origins strings   allowed Origin headers for served SSE and WebSocket endpoints
      --serve-auth-token string         require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN)
      --serve-grpc string               serve gRPC PrismStream at this listen address
      --serve-reflection string         enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable)
      --serve-sse string                broadcast SSE at this listen address (/events); retains 1024 records for replay
      --serve-token-scope string        scope for minted browser URL tokens (sse, ws, or *) (default "*")
      --serve-token-ttl duration        lifetime for minted browser URL tokens (default 15m0s)
      --serve-ws string                 broadcast WebSocket events at this listen address (/events or /ws)
      --sse string                      alias for --serve-sse
      --strict-protocol                 exit with an error before streaming if the RPC reports a protocol version newer than the supported range
      --tls-auto-reload                 dynamically reload TLS certificate on file change
      --tls-cert string                 path to TLS certificate file (PEM)
      --tls-client-ca string            require and verify client certificates signed by this CA (PEM); enables mTLS
      --tls-key string                  path to TLS private key file (PEM)
      --wire-log string                 write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr)
      --wire-log-max-body int           maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture)
      --ws string                       alias for --serve-ws
```

### SEE ALSO

* [prism](prism.md)	 - Tail, filter and decode live Stellar and Soroban data

