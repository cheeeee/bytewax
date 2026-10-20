"""Compare window queues in fresh processes, with a whole-run 55 second cap.

Run with the same Python interpreter and compatible release extensions::

    python examples/benchmark_ordered_shortlist.py \
        --main /path/to/main --candidate /path/to/candidate --output /tmp/windows

Optional --lookup and --heap checkouts compare earlier implementations. The
million-event main anchor runs once to fit the budget; other cases run twice.
A timeout is recorded as incomplete, never as a performance measurement.
"""

import argparse
import hashlib
import json
import os
import platform
import random
import statistics
import subprocess
import sys
import time
from pathlib import Path

CASES = [
    ("stalled", 10, 0),
    ("stalled", 100, 0),
    ("stalled", 10000, 0),
    ("stalled", 100000, 0),
    ("moving", 100000, 0),
    ("moving", 1100000, 3000),
    ("shuffled", 200000, 100000),
    ("scattered", 100000, 0),
]


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--main", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--lookup", type=Path)
    parser.add_argument("--heap", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    start = time.monotonic()
    deadline = start + 55
    args.output.mkdir(parents=True, exist_ok=False)
    script = Path(__file__).with_name("benchmark_ordered_buffer.py")
    variants = {
        label: path.resolve()
        for label in ("main", "candidate", "lookup", "heap")
        if (path := getattr(args, label)) is not None
    }
    fingerprints = {}
    for label, path in variants.items():
        if subprocess.check_output(["git", "status", "--porcelain"], cwd=path):
            msg = f"Commit {label} before benchmarking"
            raise RuntimeError(msg)
        fingerprints[label] = {
            "head": subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=path, text=True
            ).strip(),
            "windowing_sha256": sha(path / "pysrc/bytewax/operators/windowing.py"),
            "native_sha256": sha(next((path / "pysrc/bytewax").glob("_bytewax*.so"))),
        }
    config = {
        "python": sys.version,
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
        "load_start": os.getloadavg(),
        "budget_seconds": 55,
        "fingerprints": fingerprints,
        "harness_sha256": sha(Path(__file__)),
        "workload_sha256": sha(script),
        "note": (
            "No discarded warmups; fresh process per sample. Two repeats except "
            "the million-event stalled anchor (one)."
        ),
    }
    (args.output / "config.json").write_text(json.dumps(config, indent=2))
    plan = []
    rng = random.Random(20261020)
    for repeat in range(2):
        for scenario, events, lag in CASES:
            labels = list(variants)
            if scenario == "stalled" or (scenario == "moving" and lag == 0):
                labels = [label for label in labels if label != "heap"]
            rng.shuffle(labels)
            plan.extend((scenario, events, lag, label, repeat) for label in labels)
    labels = [label for label in variants if label != "lookup"]
    rng.shuffle(labels)
    plan.extend(("stalled", 1000000, 0, label, 0) for label in labels)
    rows = []
    digests = {}
    with (args.output / "raw.jsonl").open("w", buffering=1) as output:
        for scenario, events, lag, label, repeat in plan:
            row = {"variant": label, "repeat": repeat}
            command = [
                sys.executable,
                str(script),
                "--scenario",
                scenario,
                "--events",
                str(events),
                "--lag",
                str(lag),
            ]
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            sample_start = time.monotonic()
            try:
                result = subprocess.run(
                    command,
                    check=True,
                    capture_output=True,
                    text=True,
                    env={**os.environ, "PYTHONPATH": str(variants[label] / "pysrc")},
                    timeout=remaining,
                )
            except subprocess.TimeoutExpired:
                output.write(
                    json.dumps(
                        {
                            **row,
                            "scenario": scenario,
                            "events": events,
                            "status": "timeout",
                        }
                    )
                    + "\n"
                )
                break
            row.update(json.loads(result.stdout))
            case = (scenario, events, lag)
            assert row["digest"] == digests.setdefault(case, row["digest"])
            row.update(status="ok", wall_seconds=time.monotonic() - sample_start)
            rows.append(row)
            output.write(json.dumps(row) + "\n")
    summary = []
    for scenario, events, lag, label in dict.fromkeys(r[:4] for r in plan):
        samples = [
            r
            for r in rows
            if (r["scenario"], r["events"], r["lag"], r["variant"])
            == (scenario, events, lag, label)
        ]
        if not samples:
            continue
        timings = [r["seconds"] for r in samples]
        summary.append(
            {
                "scenario": scenario,
                "events": events,
                "lag": lag,
                "variant": label,
                "samples": len(samples),
                "seconds": statistics.median(timings),
                "min_seconds": min(timings),
                "max_seconds": max(timings),
                "peak_rss_mib": statistics.median(r["peak_rss_mib"] for r in samples),
            }
        )
    report = {
        "elapsed_seconds": time.monotonic() - start,
        "planned": len(plan),
        "completed": len(rows),
        "summary": summary,
    }
    (args.output / "summary.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
