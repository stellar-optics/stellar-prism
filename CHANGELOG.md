# Changelog

## Unreleased

### Breaking changes

- `pkg/stream`: `NewTailer` now returns `(*Tailer, error)` and validates its
  options up front through `Options.Validate`. An invalid gap strategy is
  reported as an error naming the accepted values (`fail`, `resume`) instead of
  silently falling back to `GapFail`. Negative limits and invalid adaptive
  bounds are rejected the same way.
