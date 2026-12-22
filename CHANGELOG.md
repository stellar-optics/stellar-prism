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

- `pkg/sink`: `ParquetSink` no longer truncates the day's output when it
  starts. It used to `os.Create` `dt=<day>/records.parquet`, losing that day's
  rows after a restart, and wrote the Parquet footer only on `Close`, so the
  file was unreadable until then. It now writes each flush, day change and
  batch of `DefaultParquetBatchSize` rows as a new
  `dt=<day>/records-NNNNNN.parquet` part through a temporary file and a
  rename, continuing after the parts already there. A `records.parquet` left
  by an earlier version is never touched. The five-column schema is unchanged
  (#538).
