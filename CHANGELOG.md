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

### Breaking changes

- `pkg/stream`: `NewTailer` now returns `(*Tailer, error)` and validates its
  options up front through `Options.Validate`. An invalid gap strategy is
  reported as an error naming the accepted values (`fail`, `resume`) instead of
  silently falling back to `GapFail`. Negative limits and invalid adaptive
  bounds are rejected the same way.
