# Changelog

## Unreleased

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
