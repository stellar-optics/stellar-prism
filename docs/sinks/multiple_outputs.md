# Several outputs: isolation, circuit breakers and failure policies

When a stream writes to more than one output (stdout plus `--webhook-url`,
`--sink-kafka-*`, `--output-file` and so on), prism puts every output behind
its own **bulkhead**:

- **Own queue and goroutine.** Each output has its own worker goroutine and a
  bounded queue of 256 records. A slow output works through its own queue at
  its own pace, so it never delays the others.
- **Own circuit breaker.** An output that keeps failing has its deliveries
  rejected straight away, instead of every one waiting out a timeout.
- **One failure policy.** It decides what a failed delivery means for the
  stream.

The stream commits its resume position only after every output has flushed. So
whatever the policy, a restart never skips a record an output was supposed to
take.

## Failure policy

`--sink-failure-policy` decides what happens when an output cannot take a
record: its write failed, its breaker is open, or (best-effort and dlq only)
its queue is full.

| Policy | A failed delivery | A full queue | Use it when |
|---|---|---|---|
| `fail-fast` (default) | stops the stream; the failure is reported at the next flush and the run exits non-zero, resuming from the last committed position | waits for room (backpressure) | every output must have every record |
| `best-effort` | is dropped for that output only, counted and logged; the other outputs and the stream carry on | drops the record for that output | an output is optional, such as a metrics or chat sink |
| `dlq` | is written to `--sink-failure-dlq` as a dead letter entry (stage `delivery`, one JSON line per failure, in the same format as `--dlq-file`); only a failure to write that file stops the stream | is written to the dead letter file | records must not be lost, but one down output must not stop the rest |

`abort-all` and `continue-and-dlq`, the earlier library names, still mean
`fail-fast` and `dlq`.

Under `dlq`, a write that an output rejects is dead-lettered. An output that
*accepts* records and then fails to flush them (a batching webhook whose final
POST fails, for example) cannot say which records were lost. That failure
therefore stops the stream, as under `fail-fast`, rather than being guessed
at.

## Circuit breaker

Each output's breaker has three states:

- **closed:** deliveries go through. After `--sink-breaker-threshold`
  consecutive failures (default 5) the breaker opens.
- **open:** deliveries are rejected without calling the output, and are
  handled by the failure policy. After `--sink-breaker-cooldown` (default
  30s) the breaker is half-open.
- **half-open:** the next delivery is a probe. If it succeeds the breaker
  closes; if it fails the breaker opens again for another cooldown.

A negative `--sink-breaker-threshold` disables the breaker.

Each output's state is exported as the OpenTelemetry gauge
`prism.sink.breaker.state`, with `0` closed, `1` half-open and `2` open. The
gauge carries `sink` and `index` attributes that identify the output, so an
alert on `prism.sink.breaker.state == 2` fires while an output is being
skipped.

## Examples

```sh
# Keep printing and archiving even while the webhook is down; count the drops.
prism events --contract CBGSB... --follow \
  --webhook-url https://hooks.example.com/prism \
  --output-file events.ndjson \
  --sink-failure-policy best-effort

# Never lose a record: whatever the webhook cannot take is dead-lettered to a
# file, and `prism dlq replay webhook-failures.dlq.ndjson` sends it again later.
prism events --contract CBGSB... --follow \
  --webhook-url https://hooks.example.com/prism \
  --sink-failure-policy dlq --sink-failure-dlq webhook-failures.dlq.ndjson
```

## `--sink-fanout-async`

`--sink-fanout-async` is an older, separate fanout. It also gives each output
its own buffered worker and applies `--sink-fanout-overflow` when a buffer
fills, but it has no circuit breaker, and an output's write failures are only
logged. The fanout described on this page is the default whenever there is
more than one output, and it is the one these flags configure.
