# Benchmarks

prism's streaming core has an offline benchmark suite sized around the
operational target of **50,000 events per second**. This page records baseline
throughput and memory numbers and explains how to reproduce and compare them.
For how to act on the numbers (pooling, pprof, `GOGC`/`GOMEMLIMIT`), see
[docs/performance/tuning_and_profiling.md](performance/tuning_and_profiling.md).

Sources: [`pkg/stream/bench_test.go`](../pkg/stream/bench_test.go),
[`pkg/stream/record_bench_test.go`](../pkg/stream/record_bench_test.go).
Checkpoint costs are in [Checkpoint modes](#checkpoint-modes).

---

## Running

```sh
make bench
# equivalent to:
go test -run '^$' -bench 'FiftyThousandEvents' -benchmem ./pkg/stream

# include the pooled page-buffer comparison and repeat for stable numbers
go test -run '^$' -bench 'FiftyThousandEvents|EventPipelineAllocations' \
  -benchmem -count=6 ./pkg/stream | tee new.txt
```

The suite uses a fixed in-memory source and no wall-clock waits: no network,
no RPC, and the same record IDs every run. Each `FiftyThousandEvents`
iteration pushes a 50,000-event corpus (5,000 ledgers × 10 events, served in
500-record pages) through real code paths. Custom metrics save you doing the
division by hand:

| Metric | Meaning |
|---|---|
| `events/op` | events per iteration (always 50,000) |
| `events/s` | throughput |
| `allocs/event` | heap allocations per event |
| `bytes/event` | heap bytes allocated per event |

---

## Baseline results

**Environment:** Apple M4 (10 cores), macOS, `go1.26.0 darwin/arm64`,
commit `77a9287`, `-count=3`, median shown. Normal build (no `-race`).

### Throughput and allocation per event

| Benchmark | What it measures | events/s | ns/op (50k events) | allocs/event | bytes/event |
|---|---|---:|---:|---:|---:|
| `BenchmarkTailerFiftyThousandEvents/raw` | tailer, reorder buffer and sink seam end to end | **5.59 M** | 8.95 ms | 0.077 | 370 |
| `BenchmarkTailerFiftyThousandEvents/dedup` | same path with the `--dedup-window` sink | **3.92 M** | 12.77 ms | 1.08 | 423 |
| `BenchmarkDedupSinkFiftyThousandEvents` | fingerprinting plus the bounded de-dup ring | 12.6 M | 3.97 ms | 1.00 | 54 |
| `BenchmarkReorderBufferFiftyThousandEvents` | per-ledger sorting and release | 15.0 M | 3.33 ms | 0.0086 | 152 |
| `BenchmarkEventKeyFiftyThousandEvents` | the de-duplication key alone | 49.5 M | 1.01 ms | 1.00 | 48 |

Per iteration (50,000 events):

| Benchmark | B/op | allocs/op |
|---|---:|---:|
| `Tailer…/raw` | 18.5 MB | 3,840 |
| `Tailer…/dedup` | 21.2 MB | 53,861 |
| `DedupSink…` | 2.7 MB | 50,021 |
| `ReorderBuffer…` | 7.6 MB | 431 |
| `EventKey…` | 2.4 MB | 50,000 |

### Pooled vs unpooled page buffers

`BenchmarkEventPipelineAllocations` maps one 200-event RPC page
(`DefaultPageLimit`) into records and de-duplicates IDs, with and without the
`sync.Pool`-backed buffers in `pkg/stream/record.go`:

| Variant | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| unpooled | 25,500 | 72,776 | 214 |
| pooled | 20,300 | 32,056 | 201 |
| **change** | **−20%** | **−56%** | −6% |

The pooled slice and ID map account for the drop in bytes. The ~1 allocation
left per event is the record's `*Event` payload, which stays owned by sinks.

### Memory budget

`TestStreamingFiftyThousandEvents` runs the same corpus as an ordinary test
(so it runs in CI with `make test`) and enforces:

- every event delivered exactly once, in order;
- throughput ≥ 50,000 events/s (with a lower floor under `-race`);
- **≤ 8,192 bytes allocated per event**, measured over the whole run with
  `runtime.MemStats.TotalAlloc` (the measured ~423 B/event on the dedup path
  leaves wide headroom);
- no goroutines left behind.

### Reading the numbers

- The raw tailer path runs at **over 100× the 50k events/s target** on this
  machine. In production, prism is bound by RPC latency and output encoding,
  not by the core.
- `--dedup-window` costs about **30% throughput and 1 allocation per event**.
  Turn it on only if your RPC re-serves events.
- The reorder buffer is effectively allocation-free per event. Its ~430
  allocations per run are per page, not per event.
- These are diagnostics, not contracts. The contract is the test's throughput
  floor and allocation ceiling. A slower CI runner reports lower absolute
  numbers. Earlier reference runs in
  [docs/architecture.md](architecture.md#performance-benchmarks-pkgstreambench_testgo)
  saw ~1.4 M events/s raw on CI hardware.

---

## Checkpoint modes

`BenchmarkCheckpointModes` runs the tailer against a real `StateFile` in a
temporary directory, so every checkpoint pays for a file sync and a
directory sync (two fsyncs). The corpora: **dense** has 1,000 events at 10 per
ledger; **sparse** has 500 events at one per ledger, so `ledger` mode meets a
boundary at every record; **slow** is 500 dense events delivered to a sink
that takes 2 ms per record. Slow delivery is the case `ledger` mode is for:
a page takes long enough to deliver that a crash inside it is worth bounding.

```sh
go test -run '^$' -bench 'CheckpointModes' -benchtime=3x ./pkg/stream
```

**Environment:** Apple M4, macOS (APFS, where an fsync is about 4.6 ms),
`go1.26.0 darwin/arm64`, `-benchtime=3x`.

| Corpus | Mode | fsyncs/op | events/s | Replay bound after a crash |
|---|---|---:|---:|---|
| dense | `page` | 12 | 17,500 | the page so far |
| dense | `ledger` | 200 | 1,085 | the ledger in progress |
| dense | `ledger`, 250ms batch (CLI default) | 12 | 18,100 | ledger in progress + 250ms of ledgers |
| dense | `record` | 2,010 | 100 | nothing flushed |
| sparse | `page` | 8 | 14,200 | the page so far |
| sparse | `ledger` | 1,000 | 108 | the ledger in progress |
| sparse | `ledger`, 250ms batch | 8 | 13,500 | ledger in progress + 250ms of ledgers |
| sparse | `record` | 1,006 | 106 | nothing flushed |
| slow | `page` | 8 | 425 | the page so far (about 400 ms of delivery) |
| slow | `ledger`, 250ms batch | 12 | 418 | ledger in progress + 250ms of ledgers |

Reading the numbers:

- With the default 250 ms window, `ledger` mode costs **1.7%** of
  throughput over `page` on the slow sink: four more fsyncs per 500 records.
  On a fast backfill it costs nothing measurable, because the whole run
  fits inside the window and only page boundaries commit.
- The window bounds the overhead whatever the event density. At most one
  extra checkpoint (two fsyncs) per window, so with an fsync latency *F*
  the worst case is 2*F*/250 ms. That is about 3.7% of wall time on this
  disk, and less where fsync is cheaper.
- Without the window (`--checkpoint-batch 0`) every ledger is committed, and
  on a disk with a slow fsync that is as expensive as `record` mode once
  events are sparse. Use it only when replaying even one batch window is
  unacceptable.
- A stream following the network closes a ledger about every five seconds.
  There `ledger` mode commits each ledger individually for about two fsyncs
  per ledger, whatever the window.

`TestCheckpointModesBoundTheReplayAfterACrash` checks the replay column by
killing a real process with `os.Exit` inside the sink and restarting from the
state file it left behind.

---

## Comparing a change

Use [`benchstat`](https://pkg.go.dev/golang.org/x/perf/cmd/benchstat) with
enough samples for a meaningful comparison:

```sh
go install golang.org/x/perf/cmd/benchstat@latest

git stash
go test -run '^$' -bench . -benchmem -count=10 ./pkg/stream > old.txt
git stash pop
go test -run '^$' -bench . -benchmem -count=10 ./pkg/stream > new.txt

benchstat old.txt new.txt
```

Include the `benchstat` output in any PR that touches `pkg/stream` hot paths
(`tail.go`, `events.go`, `record.go`, `reorder.go`, `dedup.go`).

To see *why* a number moved, profile the benchmark directly:

```sh
go test -run '^$' -bench 'TailerFiftyThousandEvents/raw' \
  -cpuprofile cpu.out -memprofile mem.out ./pkg/stream
go tool pprof -top -sample_index=alloc_space mem.out
```

For profiling a live node, see
[Live profiling with pprof](performance/tuning_and_profiling.md#2-live-profiling-with-pprof).

## Continuous tracking

Pull requests touching `pkg/stream` run the full suite with
`-count=10` on the merge base and the PR head, back to back on the
same runner (`.github/workflows/bench.yml`). The job summary carries a
`benchstat` comparison; the gate is **allocs/op**, which is
deterministic on shared runners — a benchmark whose allocations grow
by more than 2% fails the job. `ns/op` is reported for information
only. To reproduce locally:

```sh
make bench-ci > head.txt        # on your branch
git stash && make bench-ci > base.txt && git stash pop
make bench-compare BASE=base.txt HEAD=head.txt
```

A scheduled weekly run on `main` regenerates the recorded baseline
below and opens a PR when it moves, so the numbers here keep their
provenance.

<!-- bench-baseline:begin -->

_Scheduled run on `main`, 2026-12-28, GitHub-hosted runner, `-count=10`, medians. Regenerated by `.github/workflows/bench.yml`; do not edit by hand._

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| `BenchmarkCheckpointModes/dense/ledger` | 73,759,517 | 0 | 0 |
| `BenchmarkCheckpointModes/dense/ledger-batch-250ms` | 13,648,065 | 0 | 0 |
| `BenchmarkCheckpointModes/dense/page` | 4,602,434 | 0 | 0 |
| `BenchmarkCheckpointModes/dense/record` | 1,185,847,482 | 0 | 0 |
| `BenchmarkCheckpointModes/slow/ledger-batch-250ms` | 1,071,652,250 | 0 | 0 |
| `BenchmarkCheckpointModes/slow/page` | 1,066,185,082 | 0 | 0 |
| `BenchmarkCheckpointModes/sparse/ledger` | 588,900,500 | 0 | 0 |
| `BenchmarkCheckpointModes/sparse/ledger-batch-250ms` | 3,090,244 | 0 | 0 |
| `BenchmarkCheckpointModes/sparse/page` | 4,498,106 | 0 | 0 |
| `BenchmarkCheckpointModes/sparse/record` | 394,643,625 | 0 | 0 |
| `BenchmarkDedupSinkFiftyThousandEvents` | 7,845,559 | 0 | 0 |
| `BenchmarkEventKeyFiftyThousandEvents` | 1,850,772 | 0 | 0 |
| `BenchmarkEventPipelineAllocations/pooled` | 251,784 | 565,047 | 1801 |
| `BenchmarkEventPipelineAllocations/unpooled` | 270,546 | 605,578 | 1814 |
| `BenchmarkExtractEvents_Pooled` | 3,401,819 | 6,763,126 | 30984 |
| `BenchmarkExtractEvents_Standard` | 4,221,929 | 8,023,246 | 45670 |
| `BenchmarkExtractEvents_ZeroCopy` | 3,479,569 | 7,038,330 | 31616 |
| `BenchmarkFeeStatsSourceMetadataPage` | 2,112,169 | 0 | 0 |
| `BenchmarkReorderBufferFiftyThousandEvents` | 6,119,106 | 0 | 0 |
| `BenchmarkTailerFiftyThousandEvents/dedup` | 41,091,960 | 0 | 0 |
| `BenchmarkTailerFiftyThousandEvents/raw` | 30,492,854 | 0 | 0 |
| `BenchmarkTailerStateFileFiftyThousandEvents` | 118,556,990 | 0 | 0 |
| `BenchmarkTopicPatternMatcher1000/aho-corasick` | 394 | 0 | 0 |
| `BenchmarkTopicPatternMatcher1000/linear-regexp` | 31,275 | 0 | 0 |
| `BenchmarkWALAppendBatch` | 754,960 | 43,218 | 300 |
| `BenchmarkWatchlist50ContractsPoll/batched` | 20,551,850 | 79,592 | 320 |
| `BenchmarkWatchlist50ContractsPoll/sequential` | 224,557,679 | 222,468 | 2124 |

<!-- bench-baseline:end -->
