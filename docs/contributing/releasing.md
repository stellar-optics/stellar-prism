# Release checklist

Releases are cut by pushing a `v*` tag; `.github/workflows/release.yml` builds
the archives and the container image from it. This page is what a maintainer
checks before pushing that tag.

## Before tagging

- [ ] CI is green on the commit being tagged: **Build and vet**, **Lint**,
      **Test**, **Fuzz**, **CLI smoke test**, **Repository allowlist**, and the
      latest nightly **E2E (pinned Quickstart)** run.
- [ ] `CHANGELOG.md` has an entry for every user-visible change under
      `## Unreleased`; rename that heading to the version being tagged.
- [ ] Deprecations in the changelog name the release that will remove them.
- [ ] Every issue closed as **completed** since the previous tag passes the
      closed-issue audit below.

## Closed-issue audit

An issue closed as completed is a statement that the feature exists. Users and
the roadmap rely on that, so closing requires a linked, merged pull request
that implements what the issue asked for (#539).

1. List the issues closed as completed since the previous tag, with the pull
   requests GitHub links as closing them:

   ```bash
   prev=$(git describe --tags --abbrev=0)
   since=$(git log -1 --format=%cI "$prev")
   gh issue list --state closed --search "closed:>$since reason:completed" \
     --limit 200 --json number,title,closedByPullRequestsReferences \
     --jq '.[] | "#\(.number) \(.title) <- \([.closedByPullRequestsReferences[].number])"'
   ```

2. For each issue, check that:
   - at least one linked pull request is **merged**, and
   - its diff implements the issue's acceptance criteria. A `Closes #N` in an
     unrelated pull request closes the issue just the same, so read the diff,
     not only the link.
3. Reopen an issue that fails, or close it as **not planned** with a comment
   saying what exists, and re-file what is still wanted with accurate scope.
   If the docs or `docs/roadmap.md` describe the missing feature as present,
   correct them in the same release.

## Audit of 2026-12-23 (#539)

Checked against `main` at `796a5b9`. All four issues were closed as completed
by a pull request that did not implement them, so each should be reopened or
re-filed:

| Issue | Closed by | What exists on `main` | What is missing |
|---|---|---|---|
| #434 exactly-once for SQL sinks | #478 (state compaction on Windows) | The `TransactionalSink` and `Tx` interfaces in `pkg/stream/tail.go`, and the tailer skips its cursor store for such a sink. | No sink implements `BeginBatch`; the TimescaleDB and Postgres sinks still commit rows and cursor separately. |
| #443 alert cooldown, grouping and rate limits | #477 (secret files and redaction) | One alert per matching record per rule (`internal/cli/rule_engine.go`). | Any cooldown, `group_by` or rate limit. The only cooldowns in the tree are the sink circuit breaker and the RPC pool. |
| #48 multi-consumer cursor sharding | #189 (background cursor pruning) | Shared, locked state files partitioned by stream ID. | `pkg/stream/sharded_cursor.go` and any sharding model or flags. |
| #57 RPC rate limiter with 429 handling | #193 (health checker) | HTTP 429 is classified as transient and retried with the client's backoff (`pkg/rpc/client.go`). | A client-side token bucket (`pkg/rpc/ratelimit.go`) and `Retry-After` handling. `--max-rate` throttles emitted records, not RPC calls. |
