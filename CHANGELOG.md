# Changelog

## Unreleased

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
