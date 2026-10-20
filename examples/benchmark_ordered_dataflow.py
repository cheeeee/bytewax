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

import bytewax.operators as op
import bytewax.operators.windowing as win
from benchmark_ordered_buffer import ORIGIN, StalledClock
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
    args = parser.parse_args()
    if args.events <= 0 or args.lag < 0:
        parser.error("events must be positive and lag must be nonnegative")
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
        win.TumblingWindower(timedelta(days=1), ORIGIN),
        lambda: 0,
        lambda count, _: count + 1,
        lambda a, b: a + b,
    )
    result, late, meta = [], [], []
    op.output("out", windows.down, TestingSink(result))
    op.output("late", windows.late, TestingSink(late))
    op.output("meta", windows.meta, TestingSink(meta))
    start = time.perf_counter()
    run_main(flow)
    seconds = time.perf_counter() - start
    assert not late
    assert sum(count for _, (_, count) in result) == args.events
    assert len(result) == len(meta) == 1
    print(
        json.dumps(
            {
                "scenario": args.scenario,
                "events": args.events,
                "lag": args.lag,
                "seconds": seconds,
                "peak_rss_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                / (1024 * 1024 if sys.platform == "darwin" else 1024),
                "digest": hashlib.sha256(
                    repr((result, late, meta)).encode()
                ).hexdigest(),
            }
        )
    )


if __name__ == "__main__":
    main()
