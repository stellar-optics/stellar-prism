# Exec sink: pipe records to an external command

The exec sink starts a program once and writes every record to its stdin as
NDJSON, one record per line. With it, a shell script, a `jq` filter, a Python
consumer or an internal CLI can take part in a stream. You don't need to
write Go or run a webhook receiver.

- [Quick start](#quick-start)
- [What the command receives](#what-the-command-receives)
- [Acknowledgements and delivery guarantees](#acknowledgements-and-delivery-guarantees)
- [Backpressure and timeouts](#backpressure-and-timeouts)
- [Process lifecycle and failures](#process-lifecycle-and-failures)
- [Security notes](#security-notes)
- [Flag reference](#flag-reference)
- [Using it from Go](#using-it-from-go)

Implementation: [`pkg/sink/exec.go`](../../pkg/sink/exec.go).

---

## Quick start

Append every event to a file through `jq`. The command and each of its
arguments are separate flags. Nothing is split on spaces:

```bash
prism events --contract CBGSB... --follow \
  --sink-exec /usr/bin/jq \
  --sink-exec-arg -c \
  --sink-exec-arg '{id, ledger, contract}'
```

Feed a script that acknowledges each record once it has processed it, so a
record counts as delivered only after the script handled it:

```bash
prism events --contract CBGSB... --follow --state-file prism.state.json \
  --sink-exec ./consumers/ingest.py --sink-exec-ack
```

```python
#!/usr/bin/env python3
import json, sys

for line in sys.stdin:
    record = json.loads(line)
    store(record)            # your work; raise to crash and be restarted
    print("ok", flush=True)  # one acknowledgement line per record
```

The exec sink is an extra output like `--webhook-url`: the normal output
(stdout or `--output-file`) still receives every record. Add
`--output-file /dev/null` when the command is the only consumer you want.

## What the command receives

- **stdin**: one JSON object per line, byte for byte what `--json` prints. With
  `--raw`, the base64 XDR fields are kept instead of decoded values. Each line
  carries the record's `id`, which is unique and stable. Use it to
  de-duplicate.
- **End of input**: when the stream ends, or prism is stopped, stdin is closed.
  The command should finish its work and exit. It has
  `--sink-exec-shutdown-timeout` (default 10s) before it is killed.
- **stdout and stderr**: both go to prism's stderr, never to prism's stdout,
  where they would corrupt the record stream. With `--sink-exec-ack`, stdout
  is the acknowledgement channel instead. Log to stderr there.

## Acknowledgements and delivery guarantees

| Mode | A record counts as delivered when | If the command crashes |
| --- | --- | --- |
| default | it has been written into the command's stdin pipe | records still in the pipe buffer (up to 64 KiB on Linux) are lost to that process |
| `--sink-exec-ack` | the command wrote one line to its stdout for it | nothing is lost: the unacknowledged record is written again to the restarted command |

Without acknowledgements the pipe acts like a network socket: prism knows the
bytes left, not that they were handled. Use `--sink-exec-ack` whenever losing
the records in flight at a crash matters. With it, delivery is
**at-least-once**. A record the command processed but crashed before
acknowledging is sent again after the restart, so de-duplicate on `id` if
your side effects are not idempotent.

Any line on stdout counts as one acknowledgement. Write exactly one per
record and nothing else.

## Backpressure and timeouts

prism keeps no queue in front of the command: the pipe is the only buffer.
When the command reads more slowly than records arrive, the pipe fills, the
write blocks, and the stream slows to the command's pace. Memory never grows
without bound.

`--sink-exec-timeout` (default 30s) bounds that wait. A record that the
command has not read, or with `--sink-exec-ack` not acknowledged, within the
timeout marks the command as stuck. It is killed and the restart policy
decides what happens next. `--sink-exec-timeout 0` waits indefinitely, which
is pure backpressure.

## Process lifecycle and failures

The command is resolved and started when prism starts, before any record is
fetched. A missing program is reported immediately, not on the first record.

When the command exits, breaks the pipe or times out,
`--sink-exec-restart` decides what happens:

| Policy | Non-zero exit, signal, broken pipe, timeout | Exit with status 0 |
| --- | --- | --- |
| `never` | the stream stops with the error | the stream stops |
| `on-failure` (default) | restart | the stream stops: the command chose to end |
| `always` | restart | restart |

Restarts wait `--sink-exec-backoff` (default 200ms), doubling for each
consecutive restart up to `--sink-exec-max-backoff` (default 30s). After
`--sink-exec-max-restarts` (default 5) restarts without a record getting
through in between, the stream stops with the last failure. `-1` restarts
without limit. The record that was being written when the command failed is
written again to the new process. A restart re-delivers; it never skips.

When the stream stops, the cursor has not moved past the record that could
not be delivered. A run with `--state-file` resumes from it.

Each restart is logged on stderr:

```text
prism: restarting --sink-exec (attempt 1): command exited: exit status 1
```

`Close` reports a command that exits non-zero after end of input, or that
had to be killed because it did not exit within the shutdown timeout.

## Security notes

**No shell is involved.** The program is executed directly, with
`os/exec`. Each `--sink-exec-arg` arrives as one argument, exactly as typed:
spaces, quotes, `$(...)`, backticks, `;`, `|` and globs are plain text. A
command line such as `--sink-exec "jq -c ."` is refused, with a hint to pass
the arguments separately. Running `--sink-exec sh --sink-exec-arg -c
--sink-exec-arg '...'` opts back into a shell. If you do that, the script is
yours and must be written with the same care as any other shell script. Record
data never reaches the shell command line either way; it only arrives on stdin.

**Treat every record as untrusted input.** Anyone can deploy a contract that
emits arbitrary topics and values, so the bytes on stdin are attacker
controlled. Parse them as JSON. Never `eval` a field, and never interpolate
one into a shell command, SQL statement or file path without escaping it.

**Command resolution.** A bare name is looked up in `PATH` when prism starts.
The current directory is never searched, so a file named like the command in
the working directory is not picked up. Prefer an absolute path in
production. The path is resolved once, so a restart runs the same program.

**Environment.** By default the command receives only `PATH`, `HOME`, `USER`,
`LOGNAME`, `SHELL`, the temp-directory variables, the locale variables and
`TZ` (plus the variables Windows needs to start programs). prism's other
variables, including credentials such as `PRISM_*`, `AWS_*` and
`GOOGLE_*`, are not passed on. Use these flags instead:

- `--sink-exec-env KEY=VALUE` sets a variable. The value is visible in the
  process listing, so use it only for non-secrets.
- `--sink-exec-env KEY` passes that one variable through from prism's
  environment. This is the way to hand the command a secret.
- `--sink-exec-inherit-env` passes everything. Avoid it unless the command is
  as trusted as prism itself.

**Arguments are public.** Arguments appear in `ps` and in `/proc`. Do not put
secrets in `--sink-exec-arg`.

**Privileges.** The command runs as prism's user with prism's privileges.
Run prism as an unprivileged user (the published container image runs as
non-root UID 65532), and ship the program inside the image rather than
mounting one in. A command that has to do something privileged is better put
behind a narrow interface (a socket, a queue) than given prism's identity.

**Resources.** prism bounds the command's time (the timeouts) but not its CPU
or memory. Use the operating system's limits (`ulimit`, cgroups, container
limits) for that.

## Flag reference

| Flag | Default | Meaning |
| --- | --- | --- |
| `--sink-exec` | — | program to run; enables the sink |
| `--sink-exec-arg` | — | one argument, verbatim; repeat in order |
| `--sink-exec-env` | — | `KEY=VALUE` to set, or `KEY` to pass through; repeatable |
| `--sink-exec-inherit-env` | `false` | pass prism's whole environment |
| `--sink-exec-dir` | prism's | working directory |
| `--sink-exec-ack` | `false` | wait for one stdout line per record |
| `--sink-exec-restart` | `on-failure` | `never`, `on-failure` or `always` |
| `--sink-exec-max-restarts` | `5` | consecutive restarts before stopping; `-1` is unlimited |
| `--sink-exec-backoff` | `200ms` | first restart delay, doubling |
| `--sink-exec-max-backoff` | `30s` | longest restart delay |
| `--sink-exec-timeout` | `30s` | longest wait for one record to be read or acknowledged; `0` waits indefinitely |
| `--sink-exec-shutdown-timeout` | `10s` | time to exit after end of input before being killed |

Every `--sink-exec-*` option requires `--sink-exec`. `--dry-run` resolves the
command and reports it as the `exec sink` readiness check, but never starts
it.

## Using it from Go

```go
out, err := sink.NewExecSink(sink.ExecOptions{
	Command: "/usr/local/bin/ingest",
	Args:    []string{"--table", "events"},
	Env:     []string{"INGEST_TOKEN"}, // passed through from this process
	Ack:     true,
	Restart: sink.ExecRestartOnFailure,
})
if err != nil {
	return err
}
defer out.Close()
```

`ExecSink` implements `stream.Sink` and is safe for concurrent use. With
`Ack` it also implements `stream.ImmediateCheckpointer`: a record `Emit`
returned for has been processed, so the tailer can checkpoint without
waiting for a flush. It passes the shared sink conformance suite
(`streamtest.RunSinkConformance`).
