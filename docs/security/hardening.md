# Security hardening for exposed endpoints

`prism` can open several listeners and accepts credentials for many backends.
This guide lists every listener, its default bind address, how to enable TLS,
how to pass secrets safely, and a hardened deployment checklist.

The listener, redaction and file-mode facts below are tied to the code that
implements them. If the code changes, update this guide with it.

See also [SECURITY.md](../../SECURITY.md),
[KMS and state file encryption](kms_and_state_encryption.md), and the
[architecture HA section](../architecture.md#active-passive-high-availability-pkgstreamhago).

---

## Listeners, what they expose and default binds

Every listener is **off unless a flag enables it**. There are no default open
ports. The important difference is what address a flag binds when set:

| Listener | Flag(s) | Default | Bind behaviour | What it exposes |
|---|---|---|---|---|
| SSE / WebSocket | `--serve-sse` / `--sse`, `--ws` | disabled (`""`) | The literal address you pass, e.g. `127.0.0.1:8080` or `:8080` (all interfaces) | `/events` (SSE), `/events` and `/ws` (WebSocket). No authentication. |
| gRPC | `--serve-grpc` | disabled (`""`) | The literal address you pass | `PrismStream` and `EventStreamService` streams. No authentication. |
| Prometheus metrics | `--metrics-addr`, or `--metrics-port` | disabled (`""` / `0`) | `--metrics-addr` binds the literal address; `--metrics-port` becomes `:<port>` (all interfaces) unless `--metrics-addr` is also set | `/metrics` Prometheus exposition text. No authentication. |
| Health probes | `--health-port` | disabled (`0`) | `:<port>` (**all interfaces**) | `/healthz`, `/readyz`, and `/metrics` health gauges. No authentication. |
| Go profiling | `--pprof-port` | disabled (`0`) | **`127.0.0.1:<port>` only** (loopback) | `/debug/pprof/` CPU, heap, goroutine and trace profiles. |

Code references:

- Global listener flags and defaults: `internal/cli/root.go`
  (`--serve-sse`, `--ws`, `--serve-grpc`, `--metrics-port`, `--pprof-port`).
- Streaming listener flags: `internal/cli/sinks.go` (`--metrics-addr`) and
  `internal/cli/events.go` (`--health-port`).
- SSE/WebSocket/gRPC listeners bind the given address in
  `internal/cli/serve.go` (`startBroadcasts`).
- `--metrics-port` is converted to `":" + port` in `internal/cli/events.go`,
  and the metrics server calls `net.Listen("tcp", addr)` in
  `pkg/sink/prometheus.go` (`startMetricsServer`).
- Health binds `":" + port` in `internal/cli/runtime.go`
  (`startHealthServer`) and listens on `s.addr` in `pkg/stream/health.go`
  (`NewHealthServer`).
- pprof explicitly binds `127.0.0.1` in `cmd/prism/pprof.go` (`startPProf`).

> **All-interfaces warning:** `--health-port`, `--metrics-port` and a bare
> `--metrics-addr :9090` listen on every network interface. Use
> `--metrics-addr 127.0.0.1:9090`, or restrict the port with a firewall or
> Kubernetes `NetworkPolicy`. `--pprof-port` is already loopback-only.

---

## TLS

TLS is supported for the SSE, WebSocket and gRPC broadcast listeners through
`prism serve` (or the same global listener flags on another streaming command):

| Flag | Default | Meaning |
|---|---|---|
| `--tls-cert` | empty | PEM certificate file |
| `--tls-key` | empty | PEM private key file |
| `--tls-auto-reload` | `false` | Watch the cert/key files and reload on change |

- Both `--tls-cert` and `--tls-key` must be given; supplying only one is a
  startup error.
- When `--tls-auto-reload` is enabled, `sink.NewDynamicTLSReloader`
  (`pkg/sink/tls.go`) watches the certificate and key files (and their
  parent directories for atomic swaps) and swaps them in without a restart.
- The TLS config wraps the SSE/WebSocket HTTP listener and is passed to gRPC
  as server credentials in `internal/cli/serve.go` (`startBroadcasts`).
- **Metrics, health probes and pprof are plain HTTP and are not wrapped by
  `--tls-cert`/`--tls-key`.** Keep them loopback-only, or terminate TLS in a
  reverse proxy/ingress.

### What is not supported yet

- **Inbound authentication.** `prism serve` has no user authentication,
  authorization, API keys or token validation. The `--header` flag
  authenticates *outbound* RPC requests and does not protect inbound
  listeners. Put exposed listeners behind an authenticating reverse proxy, or
  bind them to a private interface.
- **Client certificate (mTLS) authentication.** Server-side `ClientAuth` is
  not configured in `internal/cli/serve.go`.
- **TLS for the metrics, health and pprof endpoints.** Use a proxy or a
  loopback bind.
- **Secret-file support for all credential flags.** Some sinks still accept
  credentials as flags; prefer their environment-variable forms below.

Update this guide when serve authentication and secret-file support land.

---

## Passing secrets safely

### Prefer environment variables over flags

Flags appear in the process list (`ps`) and shell history. Every flag can be
set with a `PRISM_<FLAG_NAME>` environment variable or a config file, in this
precedence order: CLI flag > environment > config file > default. See
[config options](../cli/config_options.md).

Flags that can carry a secret:

- `--rpc-url` (hosted providers often embed an API key in the URL)
- `--header` / `-H` (`Authorization`, API-key headers)
- `--pg-dsn` and `--state-redis-url` (database passwords in URLs)
- `--clickhouse-password`
- `--sink-es-password`, `--sink-es-api-key`
- `--webhook-secret`
- `--amqp-url`, `--sink-amqp-url` (broker password in the URL)

Prefer these environment variables:

| Secret | Preferred variable |
|---|---|
| RPC endpoint with API key | `SOROBAN_RPC_URL` (comma-separated for a pool) |
| RPC auth headers | `PRISM_HEADERS` (newline/comma-separated `Key: Value`) |
| Webhook HMAC secret | `PRISM_WEBHOOK_SECRET` |
| Elasticsearch API key | `PRISM_ES_API_KEY` |
| PostgreSQL cursor DSN | `PRISM_PG_DSN` |
| State-file passphrase | `--state-passphrase-env NAME` reading `$NAME`, or `--state-passphrase-file PATH` (a file readable only by prism, e.g. `0400`) |
| AWS credentials / KMS | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_REGION` (or a workload identity/instance role) |
| GCP credentials / KMS | `GOOGLE_OAUTH_ACCESS_TOKEN` (or `--state-kms-token-env NAME` for another variable) |

For Kubernetes, inject these from a `Secret` through `envFrom`/`secretKeyRef`
rather than putting them in `args`. For systemd, use `EnvironmentFile=` on a
root-owned file with mode `0600`.

### What is redacted in logs and `--wire-log`

`--wire-log` writes one NDJSON exchange per RPC request/response. It is
implemented by `pkg/rpc/wire_log.go` and redacts credentials before writing:

- **Headers** replaced with `[REDACTED]`: `Authorization`,
  `Proxy-Authorization`, `Cookie`, `Set-Cookie`, `X-Api-Key`, `X-Auth-Token`,
  `X-Amz-Security-Token`. Extra names can be added with
  `RedactHeaders` in the library API (the CLI uses the defaults).
- **URL credentials**: any userinfo (`user:password@`) is masked, and
  sensitive query parameters are masked: `access_token`, `api_key`,
  `apikey`, `auth`, `key`, `password`, `secret`, `token`.
- **Transport error text**: URLs, query values, passwords, headers and
  credentials that an error message might echo are masked with
  `[REDACTED]`.
- **Bodies are not redacted.** Request/response bodies are recorded up to
  `--wire-log-max-body` bytes (default 1 MiB). Use `--wire-log-max-body -1`
  to disable body capture when the stream data itself is sensitive.

Treat a wire log as sensitive operational data: store it with restrictive
permissions and do not paste it into issues.

---

## File permissions for state, audit and TLS files

prism chooses safe modes for secrets, but you should also protect the
directories and any files you create yourself.

| Path | Mode created by prism | Recommendation |
|---|---|---|
| `--state-file` (plain cursor journal) | `0600` (`pkg/stream/cursor_store.go`) | Keep in a `0700` directory owned by the prism user |
| `--state-file` lock/backup files | `0600` (`pkg/stream/state_file.go`) | Same directory as the state file |
| `--state-file` encrypted journal | `0600` (`pkg/stream/crypto_state.go`) | Same; see [KMS and state encryption](kms_and_state_encryption.md) |
| `--sink-audit-key` private key | `0600`, created with `O_EXCL` (`pkg/sink/audit_log.go`) | Back up securely; `0400` after creation is fine |
| `--sink-audit` audit log | `0644` (`pkg/sink/audit_log.go`) | Restrict with a `0700` directory or `chmod 0640` if the trail contains sensitive data |
| `--tls-key` | created by you | `0600`, owned by the prism user/root |
| `--tls-cert` | created by you | `0644` |
| `--output-file` / rotated files | `0644` (`pkg/sink/file_rotator.go`) | `0640` or a restricted directory if records are sensitive |
| `--dlq-file` / `--dlq-dir` files | `0644` (`pkg/sink/dlq.go`) | Restrict the directory; dead letters contain full records |
| `--state-passphrase-file` | created by you | `0400`, root or prism user only |

Do not place state files, audit keys, passphrase files or TLS private keys on
world-readable shared storage. Use per-service OS accounts or Kubernetes
`Secret` volumes (which are mounted with restrictive permissions).

---

## Hardened systemd unit

```ini
# /etc/systemd/system/prism.service
[Unit]
Description=prism Soroban event stream
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
DynamicUser=yes
# Writable paths only; ProtectSystem=strict makes the rest read-only.
StateDirectory=prism
LogsDirectory=prism
ReadWritePaths=/var/lib/prism /var/log/prism
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
NoNewPrivileges=yes
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectControlGroups=yes
RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX
RestrictNamespaces=yes
LockPersonality=yes
MemoryDenyWriteExecute=yes
CapabilityBoundingSet=
AmbientCapabilities=
UMask=0077

# Secrets come from an EnvironmentFile with mode 0600 (root-owned), not args.
EnvironmentFile=/etc/prism/prism.env
ExecStart=/usr/local/bin/prism events \
  --network mainnet \
  --contract CDLZF...CYSC \
  --follow --json \
  --output-file /var/log/prism/events.ndjson \
  --state-file /var/lib/prism/events.state \
  --resume \
  --sink-audit /var/lib/prism/audit.log \
  --sink-audit-key /var/lib/prism/audit.key \
  --metrics-addr 127.0.0.1:9090 \
  --health-port 8090
Restart=on-failure
RestartSec=5s
TimeoutStopSec=30s
KillSignal=SIGTERM

[Install]
WantedBy=multi-user.target
```

Notes:

- `DynamicUser=yes` runs as an ephemeral unprivileged user. `StateDirectory`
  and `LogsDirectory` create `/var/lib/prism` and `/var/log/prism` with the
  right ownership.
- `ProtectSystem=strict` leaves only `ReadWritePaths` writable.
- Keep `TimeoutStopSec` above `--drain-timeout` (default 15s) so prism can
  flush sinks and commit the final cursor.
- `UMask=0077` ensures files prism creates without an explicit mode stay
  private.

---

## Hardened Kubernetes deployment

### Pod security context

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: prism
  labels:
    app: prism
spec:
  securityContext:
    runAsNonRoot: true
    runAsUser: 65532
    runAsGroup: 65532
    fsGroup: 65532
    seccompProfile:
      type: RuntimeDefault
  containers:
    - name: prism
      image: ghcr.io/stellar-optics/stellar-prism:latest
      args:
        - events
        - --network=mainnet
        - --contract=CDLZF...CYSC
        - --follow
        - --json
        - --state-file=/var/lib/prism/events.state
        - --resume
        - --output-file=/var/log/prism/events.ndjson
        - --health-port=8090
        - --metrics-addr=0.0.0.0:9090
      envFrom:
        - secretRef:
            name: prism-secrets
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities:
          drop: ["ALL"]
      volumeMounts:
        - name: state
          mountPath: /var/lib/prism
        - name: logs
          mountPath: /var/log/prism
        - name: tmp
          mountPath: /tmp
  volumes:
    - name: state
      persistentVolumeClaim:
        claimName: prism-state
    - name: logs
      emptyDir: {}
    - name: tmp
      emptyDir: {}
```

### NetworkPolicy

Deny all traffic by default, allow ingress only from the monitoring namespace
to metrics/health, and allow egress only to RPC and sink endpoints:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: prism
  namespace: prism
spec:
  podSelector:
    matchLabels:
      app: prism
  policyTypes: ["Ingress", "Egress"]
  ingress:
    - from:
        - namespaceSelector:
            matchLabels:
              name: monitoring
      ports:
        - protocol: TCP
          port: 9090   # Prometheus /metrics
        - protocol: TCP
          port: 8090   # /healthz, /readyz, /metrics
  egress:
    # DNS
    - to:
        - namespaceSelector: {}
          podSelector:
            matchLabels:
              k8s-app: kube-dns
      ports:
        - protocol: UDP
          port: 53
        - protocol: TCP
          port: 53
    # Soroban RPC (HTTPS)
    - to:
        - ipBlock:
            cidr: 0.0.0.0/0
      ports:
        - protocol: TCP
          port: 443
    # Kafka example: restrict to the broker namespace/port instead of 0.0.0.0/0
    - to:
        - namespaceSelector:
            matchLabels:
              name: kafka
      ports:
        - protocol: TCP
          port: 9092
```

If you expose `prism serve` SSE/WebSocket/gRPC, add an ingress rule for its
port only from the gateway/ingress-controller pods, and terminate TLS with
`--tls-cert`/`--tls-key` or at the ingress. Do not expose `--ws`/`--serve-sse`
or gRPC without authentication in front.

For bearer-token authentication, prefer `--serve-auth-token-file` (or
`PRISM_SERVE_AUTH_TOKEN_FILE`) over `--serve-auth-token`, so the token does
not leak into `ps`, shell history, or process arguments. The token file must be
owned by the prism user and readable only by its owner (mode `0600` or
stricter); group- or world-readable files are refused. The token value is
never printed in errors or logs.

A bearer token does **not** make a plaintext listener on a non-loopback address
safe: the token travels in cleartext. prism prints a startup warning for
token-over-plaintext binds and refuses them unless
`--insecure-allow-plaintext` is set. Prefer TLS, or bind to `127.0.0.1`.

Broadcast listeners bound the resources a subscriber can consume:

- `--serve-max-clients` (default 1024, `0` disables) returns HTTP `503` with
  `Retry-After` when the client cap is reached.
- `--serve-client-buffer` (default 64) sets each subscriber's live queue depth.
- `--serve-history` (default 1024) sets the replay ring capacity. Emission is
  O(1) in history size; history is a fixed-size ring, not a shifted slice.

When a slow subscriber's queue overflows, it is disconnected with an explicit
reason instead of being dropped silently: SSE receives a terminal
`event: lagged` frame carrying `last_delivered_id`, and WebSocket closes with
code `1013` and the same last delivered ID so clients can reconnect and resume.
Drops, lost frames, and active clients are exposed through the broadcast
metrics.

Put credentials in a `Secret` named `prism-secrets` with keys such as
`SOROBAN_RPC_URL`, `PRISM_HEADERS`, `PRISM_WEBHOOK_SECRET`,
`PRISM_STATE_PASSPHRASE` (referenced by `--state-passphrase-env`), and AWS/GCP
variables. Do not put them in `args` or `env.value`.

---

## Checklist

- [ ] Only the listeners you need are enabled; every unused listener flag is
      empty or `0`.
- [ ] `--metrics-addr` uses `127.0.0.1:PORT` (or a private interface) or the
      port is protected by a `NetworkPolicy`/firewall. `--metrics-port` and
      `--health-port` bind all interfaces, so protect them.
- [ ] `--pprof-port` is only enabled temporarily and remains loopback-only.
- [ ] Exposed SSE/WebSocket/gRPC listeners sit behind an authenticating proxy
      or TLS, or are bound to loopback/a private interface. If bearer auth is
      used, the token comes from a `0600` token file, not a flag, and
      `--insecure-allow-plaintext` is not set on non-loopback binds.
- [ ] `--serve-max-clients`, `--serve-client-buffer` and `--serve-history` are
      sized for the expected subscriber count and monitored for drops.
- [ ] `--tls-cert` and `--tls-key` are both set for exposed broadcast listeners;
      `--tls-auto-reload` is considered for automated renewals.
- [ ] Metrics/health/pprof TLS or loopback protection is in place (TLS flags do
      not cover them).
- [ ] Credentials come from environment variables or config files loaded
      from a secret store, not from command-line flags.
- [ ] `SOROBAN_RPC_URL`/`PRISM_HEADERS`/DSNs/broker URLs are not visible in
      `ps`, shell history, or CI logs.
- [ ] `--wire-log` is only enabled during debugging, stored privately, and
      `--wire-log-max-body -1` is used if response bodies are sensitive.
- [ ] `--state-file` lives in a directory writable only by the prism user;
      encrypted with a passphrase or KMS on shared/regulated storage.
- [ ] `--sink-audit-key` is `0600` (or `0400`) and backed up; the audit log is
      restricted if its contents are sensitive.
- [ ] TLS private keys are `0600` and readable only by the prism user.
- [ ] The service runs as a non-root user (`DynamicUser=yes` on systemd;
      `runAsNonRoot` + `readOnlyRootFilesystem` on Kubernetes).
- [ ] `ProtectSystem=strict` + `ReadWritePaths` (systemd) or writable volumes
      only for state/logs (Kubernetes).
- [ ] Egress is restricted to RPC, DNS and the configured sinks.
- [ ] Kubernetes secrets are mounted via `Secret`, not literal `args`/`env`
      values.
- [ ] `TimeoutStopSec` / grace period exceeds `--drain-timeout` so state is
      committed on shutdown.
