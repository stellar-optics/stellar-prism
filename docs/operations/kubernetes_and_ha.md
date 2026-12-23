# Kubernetes Deployment and High-Availability Leader Election

This guide covers running `prism` as a cloud-native container workload with active-passive leader election.

## Container Image

Tagged releases publish a multi-arch (`linux/amd64`, `linux/arm64`) distroless static image to GitHub Container Registry:

```bash
docker run --rm ghcr.io/stellar-optics/prism:latest version
```

The image is built from `gcr.io/distroless/static-debian12:nonroot` with `CGO_ENABLED=0` and runs as non-root UID `65532`.

## Kubernetes Manifests

Ready-to-use manifests live in [`deploy/kubernetes/`](../../deploy/kubernetes/):

- `rbac.yaml` - `ServiceAccount`, `Role`, and `RoleBinding` granting permissions on `coordination.k8s.io/v1` `leases`.
- `configmap.yaml` - example `prism` configuration (`config.yaml`).
- `deployment.yaml` - 2-replica `Deployment` with leader election, non-root `securityContext`, `/healthz` liveness probe, `/readyz` readiness probe, and `terminationGracePeriodSeconds: 35` aligned with `--drain-timeout=30s`.
- `service.yaml` - `ClusterIP` `Service` exposing health/metrics (`8080`) and stream (`9090`) ports.
- `pdb.yaml` - `PodDisruptionBudget` with `minAvailable: 1`.
- `kustomization.yaml` - Kustomize entry point.

Deploy with Kustomize:

```bash
kubectl apply -k deploy/kubernetes/
```

## Leader Election Backends (`--ha-backend`)

`prism` supports four leader election backends via `--ha-backend`:

| Backend | Required / Key Flags | Notes |
|---|---|---|
| `file` | `--ha-lease-file <path>` | POSIX advisory file lock + `<path>.lease` JSON record on a shared filesystem. Default when `--ha-lease-file` is set. |
| `postgres` | `--ha-pg-dsn <dsn>` (or `--pg-dsn` / `$PRISM_PG_DSN`), `--ha-pg-table`, `--ha-lease-name` | Atomic conditional `UPDATE ... WHERE expires_at <= now` takeover with monotonic `epoch` column. |
| `redis` | `--ha-redis-url <url>` (or `--state-redis-url` / `$PRISM_STATE_REDIS_URL`), `--ha-lease-name` | `SET NX` lease with TTL renewal and persistent `<key>:epoch` monotonic counter. |
| `kubernetes` | `--ha-k8s-lease-name` (or `--ha-lease-name`), `--ha-k8s-namespace` | Native `coordination.k8s.io/v1` `Lease` using the in-cluster service account, optimistic `resourceVersion` concurrency, and `spec.leaseTransitions` fencing. |

### Timing and Fencing

All backends share the same heartbeat, TTL, standby poll, and holder identity flags:

- `--ha-heartbeat` (default `5s`): leader renewal interval.
- `--ha-ttl` (default `15s`): lease validity duration without renewal (must be at least `2 * --ha-heartbeat`).
- `--ha-standby-poll` (default `200ms`): standby poll interval.
- `--ha-holder`: explicit holder identity (defaults to `$POD_NAME`, then `<hostname>-<pid>`).

Every backend maintains a strictly monotonic epoch across handovers so a partitioned leader is fenced on its next renewal and stops emitting records.

To see who holds the Kubernetes lease, or to release a wedged leader's lease so a standby takes over at once (the epoch is kept, so the old holder stays fenced), use `prism state inspect --k8s-lease prism-leader` and `prism state reset --k8s-lease prism-leader --yes`. See the [state recovery runbook](state_recovery.md#force-a-leader-handover).

### Examples

Kubernetes Lease (in-cluster):

```bash
prism serve --sse :9090 --health-port 8080 --drain-timeout 30s \
  --ha-backend kubernetes --ha-k8s-lease-name prism-leader
```

PostgreSQL Lease:

```bash
prism events --follow --pg-dsn "$PRISM_PG_DSN" \
  --ha-backend postgres --ha-lease-name prism-events
```

Redis Lease:

```bash
prism events --follow --state-redis-url "$PRISM_STATE_REDIS_URL" \
  --ha-backend redis --ha-lease-name prism:ha:events
```
