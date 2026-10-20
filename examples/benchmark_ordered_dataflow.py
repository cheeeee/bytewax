"""Check buffering through the public single-worker dataflow API.

Use the same script/interpreter and switch PYTHONPATH between checkouts.
Input and graph construction are excluded from time and included in RSS.
This measures one key and a cheap fold, not arbitrary production throughput.
"""

import argparse
import hashlib
import json
import resource
import sys
import time
from datetime import timedelta
from pathlib import Path

import bytewax.operators as op
import bytewax.operators.windowing as win
from benchmark_ordered_buffer import ORIGIN, StalledClock
from bytewax.connectors.files import FileSink
from bytewax.dataflow import Dataflow
from bytewax.testing import TestingSink, TestingSource, run_main


class Clock(win.Clock):
    def build(self, state):
        return StalledClock()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=["moving", "stalled"], required=True)
    parser.add_argument("--events", type=int, required=True)
    parser.add_argument("--lag", type=int, default=3000)
    parser.add_argument("--sink", choices=["memory", "disk"], default="memory")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--window-us", type=int, default=86400000000)
    args = parser.parse_args()
    if args.events <= 0 or args.lag < 0 or args.window_us <= 0:
        parser.error("events must be positive and lag must be nonnegative")
    if args.sink == "disk" and args.output is None:
        parser.error("disk sink needs --output")
    stalled = args.scenario == "stalled"
    data = [
        ORIGIN + timedelta(microseconds=(i * 7919) % args.events if stalled else i)
        for i in range(args.events)
    ]
    clock = (
        Clock()
        if stalled
        else win.EventClock(
            lambda value: value,
            timedelta(microseconds=args.lag),
            now_getter=lambda: ORIGIN,
            to_system_utc=lambda _: None,
        )
    )
    flow = Dataflow("benchmark")
    up = op.input("input", flow, TestingSource(data, batch_size=1000))
    up = op.key_on("key", up, lambda _: "one")
    windows = win.fold_window(
        "fold",
        up,
        clock,
        win.TumblingWindower(timedelta(microseconds=args.window_us), ORIGIN),
        lambda: 0,
        lambda count, _: count + 1,
        lambda a, b: a + b,
    )
    result, late, meta = [], [], []
    if args.sink == "disk":
        args.output.parent.mkdir(parents=True, exist_ok=True)
        encoded = op.map("encode", windows.down, json.dumps)
        file_rows = op.key_on("file_key", encoded, lambda _: "one")
        op.output("out", file_rows, FileSink(args.output))
    else:
        op.output("out", windows.down, TestingSink(result))
    op.output("late", windows.late, TestingSink(late))
    op.output("meta", windows.meta, TestingSink(meta))
    start = time.perf_counter()
    run_main(flow)
    seconds = time.perf_counter() - start
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if args.sink == "disk":
        result = [
            (key, tuple(value))
            for key, value in map(json.loads, args.output.read_text().splitlines())
        ]
    assert not late
    assert sum(count for _, (_, count) in result) == args.events
    assert (
        len(result) == len(meta) == (args.events + args.window_us - 1) // args.window_us
    )
    print(
        json.dumps(
            {
                "scenario": args.scenario,
                "events": args.events,
                "lag": args.lag,
                "sink": args.sink,
                "window_us": args.window_us,
                "output_messages": len(result),
                "output_payload_bytes": args.output.stat().st_size
                if args.sink == "disk"
                else None,
                "seconds": seconds,
                "peak_rss_mib": rss
                / (1024 * 1024 if sys.platform == "darwin" else 1024),
                "digest": hashlib.sha256(
                    repr((result, late, meta)).encode()
                ).hexdigest(),
            }
        )
    )


if __name__ == "__main__":
    main()
