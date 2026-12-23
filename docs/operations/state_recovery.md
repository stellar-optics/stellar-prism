# State inspection and recovery runbook

`prism state` reads and repairs checkpoint state, so you never have to open a
backend's files or Redis keys by hand. This runbook covers what each
subcommand does, the safety rules for changing state, and step-by-step
procedures for the incidents that need them.

- [Where state lives](#where-state-lives)
- [Safety rules](#safety-rules)
- [Subcommands](#subcommands)
- [Procedures](#procedures)
  - [Check state after an incident](#check-state-after-an-incident)
  - [Back up state before maintenance](#back-up-state-before-maintenance)
  - [Restore from an export or a backup](#restore-from-an-export-or-a-backup)
  - [Recover a damaged state file](#recover-a-damaged-state-file)
  - [Start a stream over](#start-a-stream-over)
  - [Move a journal from a file to Redis](#move-a-journal-from-a-file-to-redis)
  - [Force a leader handover](#force-a-leader-handover)
  - [Rotate the state encryption key](#rotate-the-state-encryption-key)
- [Exit codes](#exit-codes)

## Where state lives

Every subcommand takes exactly one backend:

| Backend | Select with | Holds | Written by |
| --- | --- | --- | --- |
| file | `--state-file PATH` | a JSON **state** document: each stream's resume position, high-water mark, checkpoint history and persisted dedup window | `prism events --state-file …` (and the other streaming commands) |
| file | `--state-file PATH` | a plaintext cursor **journal**, one checkpoint per line | `--resume`, `--prune-max-age`, a `.jsonl` state file |
| file | `--state-file PATH` plus a key | an encrypted cursor **journal** | `--state-passphrase-env`, `--state-passphrase-file`, `--state-kms-provider` |
| redis | `--state-redis-key KEY` and `--state-redis-url` (or `$PRISM_STATE_REDIS_URL`) | a cursor **journal** under one key | `--state-redis-url` |
| kubernetes | `--k8s-lease NAME`, `--k8s-namespace` | the **lease** that decides which replica streams | `--ha-backend kubernetes` |

The format of a `--state-file` is detected from its content, so you do not
have to say which kind it is. To open an encrypted journal, pass the key
flags the stream used (`--state-passphrase-env`, `--state-passphrase-file`,
`--state-kms-provider` with `--state-kms-key-id`), or set `$PRISM_STATE_KEY`.
Without a key the command says the file is encrypted and stops.

Inside a pod, the Kubernetes backend uses the service account, exactly as
`--ha-backend kubernetes` does. From a workstation, pass `--k8s-api-server`,
`--k8s-token-file` and, for TLS, `--k8s-ca-file`. The service account needs
`get` and `update` on `leases` in `coordination.k8s.io`, which
`deploy/kubernetes/rbac.yaml` already grants.

## Safety rules

1. **Look before you change.** `inspect`, `verify` and `export` only read.
   Run them first.
2. **Stop the writers.** Before `import`, `reset` or `rekey`, stop the
   streams that write the state, or scale the deployment to zero. Shared
   state files are updated under the same lock the streams take, so a
   running stream cannot corrupt them. But a stream that is still running
   will carry on from the position it holds in memory, and overwrite your
   change at its next checkpoint.
3. **Preview with `--dry-run`.** A changing subcommand always prints its plan
   (`plan: …`). With `--dry-run` it stops there and changes nothing.
4. **Confirm with `--yes`.** Without `--yes` a changing subcommand prints the
   plan and exits 1 without touching anything. Scripts have to opt in
   explicitly.
5. **Keep the backup.** Before rewriting a file, prism copies it to
   `<file>.backup-<unix-nanoseconds>` (mode 0600) and prints the path.
   `--no-backup` skips the copy. Redis keys and leases have no file to copy:
   `export` them first.
6. **Treat exports as secrets.** An export of an encrypted journal is written
   decrypted, and every export names your streams and positions. `-o` writes
   it with mode 0600.

## Subcommands

| Subcommand | Changes state | What it does |
| --- | --- | --- |
| `inspect` | no | Summarises the backend: streams and their positions, journal keys and their latest checkpoint, or the lease holder and expiry. `--json` for scripts. |
| `verify` | no | Checks that the backend can be read (and authenticated, when encrypted) and that its content is consistent. Reports `error:` and `warning:` findings; exits 1 on any error. `--json` for scripts. |
| `export` | no | Writes everything the backend holds as one portable JSON document (`-o FILE`, or stdout). |
| `import FILE` | yes | Replaces the backend's content with an export (`-` reads stdin). The export must be the same kind: state into a state file, journal into a journal (file or Redis). A missing `--state-file` is created in the export's format, encrypted when key flags are given. |
| `reset` | yes | State file: removes `--stream-id` streams (repeatable), or `--all`. Journal: removes `--key` checkpoints (repeatable), or `--all`. Lease: releases it. |
| `rekey` | yes | Re-encrypts a journal under a new key (`--new-passphrase-env`, `--new-passphrase-file`, `--new-kms-provider` with `--new-kms-key-id`), or encrypts a plaintext journal. |

What `verify` checks:

| Kind | Errors (exit 1) | Warnings |
| --- | --- | --- |
| state | unreadable or unknown-version file; a stream without a source; a ledger recorded without a cursor; an unknown checkpoint mode; history recorded out of order; an empty or repeated dedup fingerprint; an invalid stream ID in a shared file | `updated_at` in the future; history that moves back to an earlier ledger (a rewind or an older restore) |
| journal | an entry that fails authentication (tampered, truncated, or the wrong key); a checkpoint without a key or a cursor | a line a crash cut short (the pruner drops it); a missing `recorded_at`; a key whose cursor moves back to an earlier ledger |
| lease | epoch 0; an expiry before the last renewal | no holder; an expired lease (the holder stopped renewing) |

## Procedures

### Check state after an incident

```bash
prism state inspect --state-file /var/lib/prism/prism.state.json
prism state verify  --state-file /var/lib/prism/prism.state.json
```

If `verify` prints `ok:`, the state is sound and a restart resumes from the
positions `inspect` shows. If it reports errors, go to
[Recover a damaged state file](#recover-a-damaged-state-file).

For a leader election problem, inspect the lease. An `expired` status means
the holder stopped renewing, and a standby should take over within one
`--ha-standby-poll`:

```bash
prism state inspect --k8s-lease prism-leader --k8s-namespace streaming
```

### Back up state before maintenance

```bash
prism state export --state-file /var/lib/prism/prism.state.json -o prism-state-$(date +%F).json
prism state export --state-redis-key prism:cursor:events -o cursors-$(date +%F).json
```

The export records the backend, kind and location it came from, and when it
was taken.

### Restore from an export or a backup

1. Stop the streams that write the state.
2. Preview:

   ```bash
   prism state import prism-state-2026-12-01.json \
     --state-file /var/lib/prism/prism.state.json --dry-run
   ```

3. Apply:

   ```bash
   prism state import prism-state-2026-12-01.json \
     --state-file /var/lib/prism/prism.state.json --yes
   ```

4. `prism state verify` the result, then start the streams. They resume from
   the restored positions. Records after those positions are delivered again,
   so a restore can re-deliver records but never skips any.

To go back to a `.backup-*` file that `import`, `reset` or `rekey` left
behind, stop the streams and move the backup over the file (`mv
prism.state.json.backup-1766448000000000000 prism.state.json`). For an
encrypted journal, the backup needs the key it was written with.

### Recover a damaged state file

`verify` names the damaged stream or line.

- **One stream of a shared file is damaged** (no source, no cursor): reset
  just that stream. The other streams keep their positions:

  ```bash
  prism state reset --state-file prism.state.json --stream-id events/3f9c2a7b1d4e6f08 --yes
  ```

  The stream starts again from `--from` (or the network head) on its next
  run. Choose `--from` to cover the gap, and let `--dedup-window`
  suppress what was already delivered.

- **The file cannot be read at all** (not valid JSON, unknown version):
  restore the newest `.backup-*` or export, as above.

- **A journal line was cut short by a crash** (warning `line N`): nothing to
  do. Readers and the pruner skip the line, and the next prune removes it.

- **An encrypted journal fails authentication**: first check that you passed
  the same key the stream uses. If the key is right, the file was tampered
  with or truncated. Restore it from a backup, or reset it and resume with
  `--from`.

### Start a stream over

Reset its saved position and give the next run a starting point:

```bash
prism state reset --state-file prism.state.json --stream-id events/3f9c2a7b1d4e6f08 --yes
prism state reset --state-redis-key prism:cursor:events --key "events|contract=CBGSB..." --yes
```

To replay a few ledgers rather than start over, `prism rewind` moves a state
file's position back and keeps the rest.

### Move a journal from a file to Redis

Moving the journal lets replicas on different hosts share a cursor:

```bash
prism state export --state-file cursors.jsonl -o cursors.json
prism state import cursors.json \
  --state-redis-url "$PRISM_STATE_REDIS_URL" --state-redis-key prism:cursor:events --dry-run
prism state import cursors.json \
  --state-redis-url "$PRISM_STATE_REDIS_URL" --state-redis-key prism:cursor:events --yes
```

Then start the streams with `--state-redis-url` and `--state-redis-key
prism:cursor:events` instead of `--state-file`. The commands show the Redis
key, never the URL, which can carry credentials.

### Force a leader handover

When the leader is wedged but still renewing, or you need a standby to take
over at once without waiting for the TTL:

```bash
prism state inspect --k8s-lease prism-leader --k8s-namespace streaming
prism state reset   --k8s-lease prism-leader --k8s-namespace streaming --yes
```

`reset` clears the holder but keeps the epoch, so the next leader takes the
next epoch. If the old holder is still alive, its next renewal finds itself
fenced and it stands down, so two replicas never stream at once. Restart or
delete the wedged pod as well, so it does not compete for the lease again.

### Rotate the state encryption key

1. Stop the streams that write the journal.
2. Re-encrypt under the new key:

   ```bash
   prism state rekey --state-file cursors.jsonl \
     --state-passphrase-env OLD_PRISM_STATE_PASSPHRASE \
     --new-passphrase-env PRISM_STATE_PASSPHRASE --yes
   ```

   With a KMS, pass `--state-kms-provider`/`--state-kms-key-id` for the current
   key and `--new-kms-provider`/`--new-kms-key-id` for the new one.

3. Start the streams with the new key flags.

Every checkpoint is decrypted and sealed again, and the file is replaced in
one rename, so an interrupted rekey leaves the old file readable with the old
key. The `.backup-*` copy keeps the old encryption. Destroy it, or keep the
old key, according to your retention policy. `rekey` on a plaintext journal
encrypts it. See also
[KMS and state file encryption](../security/kms_and_state_encryption.md).

## Exit codes

| Code | Meaning |
| --- | --- |
| 0 | success; for `verify`, no errors (warnings may have been printed) |
| 1 | `verify` found errors; a change was refused (no `--yes`, a wrong kind of export, an unknown stream); or the backend could not be opened or read |
