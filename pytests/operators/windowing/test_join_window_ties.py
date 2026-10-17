"""`join_window` output with equal timestamps on different sides.

The sides of a join are merged into one stream, and the order values
from different sides arrive in isn't defined: it changes with batch
sizes and worker counts. With `ordered=True` values are applied in
timestamp order, so values with equal timestamps need a fixed order
too, or `complete` and `running` joins emit different rows for the
same input.

"""

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Tuple

import bytewax.operators as op
import bytewax.operators.windowing as win
from bytewax.dataflow import Dataflow, Stream
from bytewax.operators import JoinEmitMode, JoinInsertMode
from bytewax.operators.windowing import EventClock, TumblingWindower
from bytewax.testing import TestingSink, TestingSource, cluster_main, run_main
from pytest import mark

ALIGN_TO = datetime(2022, 1, 1, tzinfo=timezone.utc)

# `(side, secs, label)`
_Event = Tuple[str, int, str]


def _join(
    inp: List[_Event],
    batch_size: int,
    insert_mode: JoinInsertMode,
    emit_mode: JoinEmitMode,
    wait: timedelta,
    worker_count: int = 1,
) -> Dict[str, List[Tuple[Any, ...]]]:
    out: List[Tuple[str, Tuple[int, Tuple[Any, ...]]]] = []

    flow = Dataflow("test_df")
    s: Stream[_Event] = op.input("inp", flow, TestingSource(inp, batch_size))
    keyed = op.key_on("key", s, lambda e: e[2][0])
    b = op.branch("side", keyed, lambda kv: kv[1][0] == "L")
    clock: EventClock[_Event] = EventClock(
        lambda e: ALIGN_TO + timedelta(seconds=e[1]),
        wait_for_system_duration=wait,
        now_getter=lambda: ALIGN_TO,
        to_system_utc=lambda _: None,
    )
    windower = TumblingWindower(length=timedelta(seconds=60), align_to=ALIGN_TO)
    wo = win.join_window(
        "join",
        clock,
        windower,
        b.trues,
        b.falses,
        insert_mode=insert_mode,
        emit_mode=emit_mode,
    )
    op.output("out", wo.down, TestingSink(out))

    if worker_count == 1:
        run_main(flow)
    else:
        cluster_main(flow, [], 0, worker_count_per_proc=worker_count)

    rows: Dict[str, List[Tuple[Any, ...]]] = {}
    for k, (_window_id, row) in out:
        rows.setdefault(k, []).append(tuple(None if e is None else e[2] for e in row))
    return rows


# All four values have the same timestamp. One input, so the order is
# well defined; batching alone changes how the two sides interleave.
TIED = [("L", 0, "k-l1"), ("R", 0, "k-r1"), ("L", 0, "k-l2"), ("R", 0, "k-r2")]


@mark.parametrize("batch_size", [1, 2, 4])
def test_complete_join_of_equal_timestamps_is_deterministic(batch_size: int) -> None:
    rows = _join(TIED, batch_size, "last", "complete", wait=timedelta(seconds=10))

    # Equal timestamps are applied side by side: both left values, then
    # both right values.
    assert rows == {"k": [("k-l2", "k-r1")]}


@mark.parametrize("batch_size", [1, 2, 4])
def test_running_join_of_equal_timestamps_is_deterministic(batch_size: int) -> None:
    rows = _join(TIED, batch_size, "last", "running", wait=timedelta(seconds=10))

    assert rows == {
        "k": [
            ("k-l1", None),
            ("k-l2", None),
            ("k-l2", "k-r1"),
            ("k-l2", "k-r2"),
        ]
    }


@mark.parametrize("batch_size", [1, 2])
def test_equal_timestamps_at_the_watermark_are_applied_together(
    batch_size: int,
) -> None:
    # With no wait, the watermark reaches 10 as soon as either value
    # arrives. The value arriving second is then not late, and must
    # still be applied in side order with the first.
    inp = [("R", 10, "k-r"), ("L", 10, "k-l")]

    rows = _join(inp, batch_size, "last", "running", wait=timedelta(0))

    assert rows == {"k": [("k-l", None), ("k-l", "k-r")]}


def _many_ties() -> List[_Event]:
    # Three keys, each with groups of four values per timestamp that
    # alternate right, left, right, left. Large batches deliver all the
    # left values of a batch first, so the arrival order of each group
    # changes with batching.
    return [
        ("R" if x % 2 == 0 else "L", x // 4, f"{'abc'[(x // 4) % 3]}-{x}")
        for x in range(120)
    ]


@mark.parametrize("worker_count", [1, 2, 3])
@mark.parametrize("batch_size", [1, 2, 3, 8, 1000])
@mark.parametrize("insert_mode", ["first", "last", "product"])
@mark.parametrize("emit_mode", ["complete", "final", "running"])
def test_join_with_equal_timestamps_independent_of_batching_and_workers(
    emit_mode: JoinEmitMode,
    insert_mode: JoinInsertMode,
    batch_size: int,
    worker_count: int,
) -> None:
    # Wait long enough that no value is late.
    wait = timedelta(days=1)
    expected = _join(_many_ties(), 1, insert_mode, emit_mode, wait)

    rows = _join(_many_ties(), batch_size, insert_mode, emit_mode, wait, worker_count)

    assert rows == expected
