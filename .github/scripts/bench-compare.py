#!/usr/bin/env python3
"""Compare two `go test -bench -benchmem` outputs and flag allocation
regressions.

Usage: bench-compare.py BASE.txt HEAD.txt [THRESHOLD_PERCENT]

Allocations per op are the gating signal: they are deterministic on
shared CI runners, unlike ns/op, which is reported for information
only. Exits 1 when any benchmark present in both runs increases
allocs/op by more than the threshold (default 2%), or when a benchmark
disappears from the head run. Prints a Markdown table for the job
summary.
"""

import re
import statistics
import sys

LINE = re.compile(
    r"^(Benchmark\S+?)(?:-\d+)?\s+\d+\s+([\d.]+) ns/op"
    r"(?:\s+([\d.]+) B/op)?(?:\s+([\d.]+) allocs/op)?"
)


def parse(path):
    results = {}
    with open(path) as fh:
        for line in fh:
            m = LINE.match(line.strip())
            if not m:
                continue
            name, ns, bytes_op, allocs = m.groups()
            entry = results.setdefault(name, {"ns": [], "bytes": [], "allocs": []})
            entry["ns"].append(float(ns))
            if bytes_op is not None:
                entry["bytes"].append(float(bytes_op))
            if allocs is not None:
                entry["allocs"].append(float(allocs))
    return {
        name: {k: statistics.median(v) for k, v in vals.items() if v}
        for name, vals in results.items()
    }


def pct(base, head):
    if base == 0:
        return float("inf") if head > 0 else 0.0
    return (head - base) / base * 100


def main(argv):
    if len(argv) < 3:
        print(__doc__, file=sys.stderr)
        return 2
    threshold = float(argv[3]) if len(argv) > 3 else 2.0
    base, head = parse(argv[1]), parse(argv[2])
    if not base or not head:
        print("::error::no benchmark results parsed (base=%d head=%d)"
              % (len(base), len(head)), file=sys.stderr)
        return 1

    failures = []
    print("| Benchmark | ns/op (base → head) | B/op | allocs/op | verdict |")
    print("|---|---|---|---|---|")
    for name in sorted(set(base) | set(head)):
        if name not in head:
            failures.append(f"{name}: missing from head run")
            print(f"| `{name}` | — | — | — | ❌ missing |")
            continue
        if name not in base:
            print(f"| `{name}` | new | — | {head[name].get('allocs', 0):.0f} | new |")
            continue
        b, h = base[name], head[name]
        alloc_change = pct(b.get("allocs", 0), h.get("allocs", 0))
        verdict = "ok"
        if alloc_change > threshold:
            verdict = "❌ allocs regression"
            failures.append(
                f"{name}: allocs/op {b.get('allocs', 0):.0f} → "
                f"{h.get('allocs', 0):.0f} (+{alloc_change:.1f}%, "
                f"threshold {threshold:.1f}%)")
        print(
            f"| `{name}` | {b['ns']:,.0f} → {h['ns']:,.0f} "
            f"({pct(b['ns'], h['ns']):+.1f}%) "
            f"| {b.get('bytes', 0):,.0f} → {h.get('bytes', 0):,.0f} "
            f"| {b.get('allocs', 0):.0f} → {h.get('allocs', 0):.0f} "
            f"({alloc_change:+.1f}%) | {verdict} |")

    print()
    print(f"Allocation gate: fail above +{threshold:.1f}% allocs/op. "
          "ns/op is informational only (shared-runner noise).")
    if failures:
        print("\n::error::benchmark allocation regressions:")
        for failure in failures:
            print(f"::error::{failure}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
