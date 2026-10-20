"""Interleave count comparisons and PR636 FileSink checks within 55 seconds.

Use --main, --pr, and --candidate to select clean, committed checkouts with
identical release extensions. --brokers enables real KafkaSink measurements.
The Kafka broker must already be running; this script creates isolated topics.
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


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("main", "pr", "candidate", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--brokers")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    variants = {
        name: getattr(args, name).resolve() for name in ("main", "pr", "candidate")
    }
    fingerprints = {}
    for name, checkout in variants.items():
        if subprocess.check_output(["git", "status", "--porcelain"], cwd=checkout):
            msg = f"Commit {name} before benchmarking"
            raise RuntimeError(msg)
        fingerprints[name] = {
            "head": subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=checkout, text=True
            ).strip(),
            "windowing_sha256": sha(checkout / "pysrc/bytewax/operators/windowing.py"),
            "native_sha256": sha(
                next((checkout / "pysrc/bytewax").glob("_bytewax*.so"))
            ),
        }
    assert len({value["native_sha256"] for value in fingerprints.values()}) == 1
    plan = []
    rng = random.Random(20261021)

    def add(family, scenario, events, sink, repeats=1, **extra):
        for repeat in range(repeats):
            names = list(variants) if family == "count" else ["main", "pr"]
            rng.shuffle(names)
            for name in names:
                plan.append(
                    {
                        "family": family,
                        "scenario": scenario,
                        "events": events,
                        "sink": sink,
                        "repeat": repeat,
                        "variant": name,
                        **extra,
                    }
                )

    for events in (10, 100, 10000, 100000, 1000000):
        add("count", "dense", events, "disk", repeats=2 if events <= 10000 else 1)
    # Keep the currently published queue's FileSink remeasurement in the shortlist.
    add("ordered", "moving", 1100000, "disk", lag=3000, window_us=86400000000)
    add("ordered", "stalled", 100000, "disk", lag=0, window_us=86400000000)
    # Frequent output control: 10,000 real file records, not only one EOF result.
    add("ordered", "moving", 100000, "disk", lag=3000, window_us=10)
    if args.brokers:
        add("count", "dense", 100000, "kafka")
    add("count", "dense", 10000, "micro")
    for scenario, events in (
        ("many_keys", 100000),
        ("sparse", 10000),
        ("tumbling", 100000),
        ("shuffled", 10000),
    ):
        add("count", scenario, events, "disk")
    topics = {}
    if args.brokers:
        from confluent_kafka.admin import AdminClient, NewTopic

        admin = AdminClient({"bootstrap.servers": args.brokers})
        suffix = str(time.time_ns())
        topics = {
            str(i): f"bytewax-count-{suffix}-{i}"
            for i, row in enumerate(plan)
            if row["sink"] == "kafka"
        }
        for future in admin.create_topics(
            [
                NewTopic(topic, num_partitions=1, replication_factor=1)
                for topic in topics.values()
            ],
            request_timeout=10,
        ).values():
            future.result(timeout=12)
    script_dir = Path(__file__).resolve().parent
    config = {
        "python": sys.version,
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
        "load_start": os.getloadavg(),
        "fingerprints": fingerprints,
        "plan": plan,
        "budget_seconds": 55,
        "topics": topics,
        "brokers": args.brokers,
        "harness_sha256": sha(Path(__file__)),
        "workload_sha256": {
            name: sha(script_dir / name)
            for name in (
                "benchmark_count_slices.py",
                "benchmark_ordered_dataflow.py",
                "benchmark_ordered_buffer.py",
            )
        },
        "note": (
            "Fresh processes; no discarded warmups. Two samples only at "
            "10/100/10000 dense disk; other cases one. Kafka broker/topic setup "
            "excluded from suite time. Timed public action is run_main including "
            "sink flush/close; readback and input/graph construction are excluded. "
            "RSS is the Python process high-water mark before readback, "
            "not total Kafka service memory."
        ),
    }
    (args.output / "config.json").write_text(json.dumps(config, indent=2))
    started = time.monotonic()
    deadline = started + 55
    rows, digests = [], {}
    with (args.output / "raw.jsonl").open("w", buffering=1) as output:
        for index, planned in enumerate(plan):
            row = dict(planned)
            row["load_start"] = os.getloadavg()
            script = (
                "benchmark_count_slices.py"
                if row["family"] == "count"
                else "benchmark_ordered_dataflow.py"
            )
            command = [
                sys.executable,
                str(script_dir / script),
                "--scenario",
                row["scenario"],
                "--events",
                str(row["events"]),
                "--sink",
                row["sink"],
            ]
            if row["sink"] == "disk":
                command += [
                    "--output",
                    str(args.output.resolve() / "files" / f"{index}.jsonl"),
                ]
            if row["sink"] == "kafka":
                command += ["--brokers", args.brokers, "--topic", topics[str(index)]]
            if row["family"] == "ordered":
                command += [
                    "--lag",
                    str(row["lag"]),
                    "--window-us",
                    str(row["window_us"]),
                ]
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                row["status"] = "skipped_budget"
            else:
                before = time.monotonic()
                try:
                    result = subprocess.run(
                        command,
                        cwd=variants[row["variant"]],
                        env={
                            **os.environ,
                            "PYTHONPATH": str(variants[row["variant"]] / "pysrc"),
                            "PYTHONHASHSEED": "0",
                        },
                        capture_output=True,
                        text=True,
                        timeout=remaining,
                        check=True,
                    )
                    row.update(json.loads(result.stdout.splitlines()[-1]))
                    key = (
                        row["family"],
                        row["scenario"],
                        row["events"],
                        "micro" if row["sink"] == "micro" else "public",
                        row.get("window_us"),
                    )
                    reference = digests.setdefault(key, row["digest"])
                    row["status"] = (
                        "ok" if reference == row["digest"] else "output_mismatch"
                    )
                    if row["family"] == "count":
                        assert row["windowing"] == str(
                            variants[row["variant"]]
                            / "pysrc/bytewax/operators/windowing.py"
                        )
                except subprocess.TimeoutExpired:
                    row["status"] = "timeout_budget"
                except subprocess.CalledProcessError as error:
                    row.update(status="error", stderr=error.stderr[-4000:])
                row["wall_seconds"] = time.monotonic() - before
            rows.append(row)
            output.write(json.dumps(row) + "\n")
            print(
                row["variant"],
                row["family"],
                row["scenario"],
                row["events"],
                row["sink"],
                row["status"],
                round(row.get("seconds", 0), 4),
                flush=True,
            )
    grouped = {}
    for row in rows:
        if row["status"] == "ok":
            key = (
                row["family"],
                row["scenario"],
                row["events"],
                row["sink"],
                row.get("window_us"),
                row["variant"],
            )
            grouped.setdefault(key, []).append(row)
    summary = []
    for (
        family,
        scenario,
        events,
        sink,
        window_us,
        variant,
    ), samples in grouped.items():
        summary.append(
            {
                "family": family,
                "scenario": scenario,
                "events": events,
                "sink": sink,
                "window_us": window_us,
                "variant": variant,
                "samples": len(samples),
                "seconds": statistics.median(s["seconds"] for s in samples),
                "min_seconds": min(s["seconds"] for s in samples),
                "max_seconds": max(s["seconds"] for s in samples),
                "peak_rss_mib": statistics.median(s["peak_rss_mib"] for s in samples),
                "output_messages": samples[0]["output_messages"],
            }
        )
    receipt = {
        "elapsed_seconds": time.monotonic() - started,
        "planned": len(plan),
        "completed": sum(row["status"] == "ok" for row in rows),
        "complete": all(row["status"] == "ok" for row in rows),
        "summary": summary,
    }
    (args.output / "summary.json").write_text(json.dumps(receipt, indent=2))
    print(
        json.dumps({key: value for key, value in receipt.items() if key != "summary"})
    )
    if not receipt["complete"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
