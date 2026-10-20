"""Measure ordered window buffering, including filling and final draining.

Run this same script with each checkout's ``pysrc`` on PYTHONPATH and a
release extension built for that checkout. For example::

    PYTHONPATH=pysrc python examples/benchmark_ordered_buffer.py \
        --scenario moving --events 1100000 --lag 3000

This is a microbenchmark of Python window logic, not end-to-end throughput.
Input construction is excluded from time but included in process peak RSS.
Use a new process per sample. ``--trace-memory`` measures Python allocations
separately: its instrumented timings must not be compared with plain runs.
"""

import argparse
import hashlib
import json
import random
import resource
import sys
import time
import tracemalloc
from datetime import datetime, timedelta, timezone
from pathlib import Path

import bytewax.operators.windowing as win

ORIGIN = datetime(2024, 1, 1, tzinfo=timezone.utc)


class StalledClock(win.ClockLogic):
    watermark = ORIGIN - timedelta(days=10)

    def before_batch(self):
        pass

    def on_item(self, value):
        return value, self.watermark

    def on_notify(self):
        return self.watermark

    def on_eof(self):
        return win.UTC_MAX

    def to_system_utc(self, timestamp):
        return None

    def snapshot(self):
        return None


def run(args):
    if args.trace_memory:
        tracemalloc.start()
    if args.scenario in {"stalled", "scattered"}:
        # A permutation for the default powers of ten, not timestamp order.
        data = [
            ORIGIN + timedelta(microseconds=(i * 7919) % args.events)
            for i in range(args.events)
        ]
        clock = StalledClock()
    else:
        data = [ORIGIN + timedelta(microseconds=i) for i in range(args.events)]
        if args.scenario == "shuffled":
            if args.lag < args.batch_size:
                msg = "shuffled benchmark requires lag >= batch size"
                raise ValueError(msg)
            rng = random.Random(714)
            for start in range(0, len(data), args.batch_size):
                chunk = data[start : start + args.batch_size]
                rng.shuffle(chunk)
                data[start : start + args.batch_size] = chunk
        clock = win.EventClock(
            lambda value: value,
            timedelta(microseconds=args.lag),
            now_getter=lambda: ORIGIN,
            to_system_utc=lambda _: None,
        ).build(None)
    logic = win._WindowLogic(
        clock,
        win.TumblingWindower(timedelta(days=1), ORIGIN).build(None),
        lambda state: win._FoldWindowLogic(
            lambda count, _: count + 1, lambda a, b: a + b, state or 0
        ),
        True,
    )
    start = time.perf_counter()
    for offset in range(0, len(data), args.batch_size):
        emitted, _ = logic.on_batch(data[offset : offset + args.batch_size])
        assert not emitted
    if args.scenario == "stalled":
        for _ in range(100):
            assert not logic.on_notify()[0]
            logic.notify_at()
    elif args.scenario == "scattered":
        # Broad disorder across blocks: min/max cannot skip most partial blocks.
        for offset in range(0, args.events, args.batch_size):
            clock.watermark = ORIGIN + timedelta(microseconds=offset)
            assert not logic.on_notify()[0]
    emitted, _ = logic.on_eof()
    seconds = time.perf_counter() - start
    assert sum(v for _, kind, v in emitted if kind == "E") == args.events
    assert not any(kind == "L" for _, kind, _ in emitted)
    result = {
        "scenario": args.scenario,
        "events": args.events,
        "lag": args.lag,
        "batch_size": args.batch_size,
        "seconds": seconds,
        "peak_rss_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        / (1024 * 1024 if sys.platform == "darwin" else 1024),
        "digest": hashlib.sha256(repr(emitted).encode()).hexdigest(),
        "windowing_file": str(Path(win.__file__).resolve()),
        "instrumented": args.trace_memory,
    }
    if args.trace_memory:
        result["traced_peak_mib"] = tracemalloc.get_traced_memory()[1] / (1024 * 1024)
        tracemalloc.stop()
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenario",
        choices=["stalled", "moving", "shuffled", "scattered"],
        required=True,
    )
    parser.add_argument("--events", type=int, default=100000)
    parser.add_argument("--lag", type=int, default=3000)
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--trace-memory", action="store_true")
    args = parser.parse_args()
    if args.events <= 0 or args.batch_size <= 0 or args.lag < 0:
        parser.error("events and batch size must be positive; lag must be nonnegative")
    print(json.dumps(run(args)))


if __name__ == "__main__":
    main()
