# Changelog

All notable changes to `stellar-prism` are documented in this file.

## Unreleased

### Breaking Changes

- **rpc**: Consolidated multi-endpoint failover into a single `rpc.Pool` type in `pkg/rpc/pool.go` (#415).
  - Removed `rpc.FailoverRpcClient`, `rpc.NewFailoverRpcClient`, `rpc.FailoverEndpoint`, `rpc.FailoverOption`, and `rpc.WithFailover*` options.
  - Moved `stream.Pool` and `stream.NewPool` from `pkg/stream` to `pkg/rpc` as `rpc.Pool` and `rpc.NewPool` (with `WithPool*` options).
  - Updated `rpc.NewMulti` to be a thin constructor returning `*rpc.Pool`.

### Added

- `prism storage` and `prism contracts` accept `--ttl-warning-ledgers`, which
  takes a ledger count or a duration such as `7d` (converted at 5 seconds per
  ledger). `--ttl-warning-persistent-ledgers` and
  `--ttl-warning-temporary-ledgers` set separate thresholds for persistent and
  temporary entries. The default stays 1000 ledgers. TTL records now include
  `ttlWarningThreshold` so consumers can see which threshold flagged them.
- **rpc**: Made `rpc.Pool` ledger-aware with per-endpoint `latestLedger`/`oldestLedger` tracking, sticky stream routing, lagging endpoint exclusion (`--rpc-max-lag`, default `10`), and retention-aware failover to prevent false gaps (#414).
- **observability**: Exposed per-endpoint head ledger, lag, and routing state in `prism doctor` and Prometheus (`prism_rpc_endpoint_latest_ledger`, `prism_rpc_endpoint_lag_ledgers`, `prism_rpc_endpoint_state`) (#414).

### Fixed

- **ha**: Atomically write HA lease records via temp file, `fsync`, `rename`, and directory `fsync`, and treat unparseable or zero-length lease records as unknown until one full TTL elapses from file mtime (#413).
- **rpc**: Implemented JSON-RPC 2.0 HTTP batching in `SDKClient.GetEventsBatch` (with automatic sequential fallback when a server rejects batch arrays), wired `EventSource.Fetch` to use `GetEventsBatch` for multi-group queries, and fixed multi-group cursor merging so sparse groups cannot advance the high-water mark past a full group's cursor (#416).

### Security

- `--metrics-port` now binds `127.0.0.1` by default, matching `--pprof-port`
  and `--health-port`. The metrics endpoint has no authentication and can
  contain contract IDs and error details, so it is no longer exposed on every
  interface implicitly. Use `--metrics-addr 0.0.0.0:9090` (or `:9090`) when
  remote scraping is required. **Kubernetes users** scraping pods over the pod
  IP must switch to `--metrics-addr 0.0.0.0:9090`.
- `prism serve` gains bearer-token authentication (`--serve-auth-token` /
  `PRISM_SERVE_AUTH_TOKEN`) for SSE, WebSocket and gRPC, plus mTLS client
  certificate verification with `--tls-client-ca`.
