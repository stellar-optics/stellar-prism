# Changelog

## Unreleased

### Security

- **Sinks/RPC:** HTTP clients (webhook, Elasticsearch, ClickHouse HTTP, RPC)
  no longer follow redirects by default. 3xx responses are treated as delivery
  errors to prevent forwarding bodies/headers/HMAC signatures to unintended
  hosts.
- **RPC:** JSON-RPC responses are capped (default 64 MiB) and oversized bodies
  fail fast with a clear error; redirect responses are rejected.
- **K8s HA lease:** projected service-account tokens (and CA bundle) are
  re-read on use; a 401 triggers a single reload+retry to avoid lease loss on
  token rotation.
- **DLQ/Audit:** dead-letter/audit/rotated files default to 0600 and DLQ dirs
  to 0700; DLQ directory writes are atomic (temp+fsync+rename) and collision-safe
  under concurrent writers. DLQ replay skips partial/corrupt entries instead of
  failing the whole run.

### Added

- CLI: `prism config show [command]` prints the effective configuration
  as YAML with each value's source (`flag`, `env:PRISM_X`, `file:/path`,
  `default`) and secrets redacted; `prism config validate [file]`
  checks a config file offline, rejecting unknown keys with their line
  number and invalid values through the same flag parsing a real
  command uses (#475).
- Metrics: one consolidated `/metrics` scrape now returns sink, health,
  Go runtime (`go_goroutines`, heap/GC) and process
  (`process_resident_memory_bytes`, `process_open_fds`) metrics, plus
  `prism_build_info{version,commit,goversion}` and
  `prism_rpc_info{endpoint,protocol_version}`. Existing metric names
  are unchanged; a sample Grafana dashboard ships in
  `docs/performance/grafana-dashboard.json` (#474).
- CI: streaming benchmarks run on PRs touching `pkg/stream`
  (`-count=10` on merge base and head, benchstat in the job summary),
  failing when allocs/op grows by more than 2%; a weekly scheduled run
  regenerates the recorded baseline in `docs/benchmarks.md` (#473).

### Changed

- Dependencies: `stellar-xdr-lens` bumped v0.2.0 → v0.3.0, the version
  stellar-focus already uses, so both tools explain and decode the
  same transaction identically (addresses render in strkey form;
  previously-undecodable ledger entry changes now decode). Dependabot
  groups `github.com/stellar-optics/*` so first-party bumps arrive as
  one PR (#463).

### Breaking changes

- `pkg/stream`: `NewTailer` now returns `(*Tailer, error)` and validates its
  options up front through `Options.Validate`. An invalid gap strategy is
  reported as an error naming the accepted values (`fail`, `resume`) instead of
  silently falling back to `GapFail`. Negative limits and invalid adaptive
  bounds are rejected the same way.

### Deprecated

- `pkg/sink`: `ParquetSink`, `NewParquetSink`, `ParquetSinkOption`,
  `WithParquetSinkCompression` and `WithParquetSinkRowGroupSize` are
  deprecated and will be removed in a future minor release. The CLI never used
  them; use `NewParquet` (#538).

### Fixed

- `pkg/sink`, CLI: the syslog sink survives a collector restart (#540). The
  CLI now connects through the new `sink.DialSyslogWriter`, which dials with a
  timeout and TCP keepalives, writes every message under a deadline, and on a
  failed write closes the connection, redials and retries the message, backing
  off between failed redials. Before, `DialSyslog` used a plain `net.Dial` and
  every `Emit` failed after a reset until `prism` restarted, and a stalled TCP
  peer could block `Emit` indefinitely. `tcp+tls://host:port` adds syslog over
  TLS (RFC 5425) with octet-counting framing (RFC 6587), also available on
  plain TCP through `SyslogDialOptions.Framing`. `DialSyslog` keeps its
  signature, now dials with a timeout and accepts `tcp+tls://`, but is never
  redialled.
- `pkg/sink`: `ParquetSink` no longer truncates the day's output when it
  starts. It used to `os.Create` `dt=<day>/records.parquet`, losing that day's
  rows after a restart, and wrote the Parquet footer only on `Close`, so the
  file was unreadable until then. It now writes each flush, day change and
  batch of `DefaultParquetBatchSize` rows as a new
  `dt=<day>/records-NNNNNN.parquet` part through a temporary file and a
  rename, continuing after the parts already there. A `records.parquet` left
  by an earlier version is never touched. The five-column schema is unchanged
  (#538).
