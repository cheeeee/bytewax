"""When values reach windows and when windows close, at the edges.

These pin down timing at exact boundaries: a value at a window's close
time, a value exactly one gap after a session, a watermark equal to a
value's timestamp, and EOF.

"""

import time
from datetime import datetime, timedelta, timezone
from typing import Any, List, Tuple

import bytewax.operators as op
import bytewax.operators.windowing as win
from bytewax.dataflow import Dataflow, Stream
from bytewax.operators.windowing import (
    EventClock,
    SessionWindower,
    SlidingWindower,
    TumblingWindower,
    Windower,
)
from bytewax.testing import TestingSink, TestingSource, run_main
from pytest import mark

ALIGN_TO = datetime(2022, 1, 1, tzinfo=timezone.utc)


def _clock(wait: timedelta) -> EventClock[int]:
    # Freeze system time so the watermark only depends on the items.
    return EventClock(
        lambda secs: ALIGN_TO + timedelta(seconds=secs),
        wait_for_system_duration=wait,
        now_getter=lambda: ALIGN_TO,
        to_system_utc=lambda _: None,
    )


def _events(inp: List[int], windower: Windower[Any], wait: timedelta) -> List[Any]:
    """Run `collect_window` and return inputs and outputs interleaved.

    Each input is recorded as `("in", x)` as it enters the window
    operator, and each closed window as `("down", (window_id, xs))`,
    so the result shows when each window was emitted.

    """
    events: List[Any] = []

    flow = Dataflow("test_df")
    s: Stream[int] = op.input("inp", flow, TestingSource(inp))
    s = op.inspect("record_in", s, lambda _step_id, x: events.append(("in", x)))
    keyed = op.key_on("key", s, lambda _: "ALL")
    wo = win.collect_window("w", keyed, _clock(wait), windower)
    down = op.key_rm("unkey", wo.down)
    down = op.inspect(
        "record_down", down, lambda _step_id, x: events.append(("down", x))
    )
    op.output("out", down, TestingSink([]))

    run_main(flow)
    return events


def test_value_at_close_time_goes_to_next_tumbling_window() -> None:
    windower = TumblingWindower(length=timedelta(seconds=10), align_to=ALIGN_TO)

    events = _events([0, 10, 20], windower, wait=timedelta(0))

    # Window 0 closes as soon as the watermark reaches 10.
    assert events == [
        ("in", 0),
        ("in", 10),
        ("down", (0, [0])),
        ("in", 20),
        ("down", (1, [10])),
        ("down", (2, [20])),
    ]


def test_value_at_close_time_goes_to_next_sliding_windows() -> None:
    # Window `i` covers `[5 * i, 5 * i + 10)`.
    windower = SlidingWindower(
        length=timedelta(seconds=10), offset=timedelta(seconds=5), align_to=ALIGN_TO
    )

    events = _events([0, 10, 20], windower, wait=timedelta(0))

    assert events == [
        ("in", 0),
        ("in", 10),
        ("down", (-1, [0])),
        ("down", (0, [0])),
        ("in", 20),
        ("down", (1, [10])),
        ("down", (2, [10])),
        ("down", (3, [20])),
        ("down", (4, [20])),
    ]


def test_value_exactly_one_gap_after_session_joins_it() -> None:
    windower = SessionWindower(gap=timedelta(seconds=5))

    events = _events([0, 5, 11, 16, 30], windower, wait=timedelta(0))

    # 5 and 16 are exactly one gap after the previous value, so they
    # extend its session; 11 and 30 are more than a gap after.
    assert events == [
        ("in", 0),
        ("in", 5),
        ("in", 11),
        ("down", (0, [0, 5])),
        ("in", 16),
        ("in", 30),
        ("down", (1, [11, 16])),
        ("down", (2, [30])),
    ]


@mark.parametrize(
    "windower",
    [
        TumblingWindower(length=timedelta(seconds=10), align_to=ALIGN_TO),
        SessionWindower(gap=timedelta(seconds=5)),
    ],
    ids=["tumbling", "session"],
)
def test_eof_closes_windows_still_waiting(windower: Windower[Any]) -> None:
    # The watermark never passes any value, so everything is still
    # queued until EOF.
    events = _events([0, 10, 20], windower, wait=timedelta(days=1))

    assert events[:3] == [("in", 0), ("in", 10), ("in", 20)]
    emitted = sorted(xs for typ, (_, xs) in events[3:] if typ == "down")
    assert emitted == [[0], [10], [20]]


def test_window_closes_on_system_time_while_input_idle() -> None:
    # With the real system clock and no wait, a window must close once
    # system time passes its end, not when the input next has data.
    emitted_at: List[float] = []
    out: List[Tuple[int, List[int]]] = []
    start = datetime.now(tz=timezone.utc)

    flow = Dataflow("test_df")
    inp: List[Any] = [0, TestingSource.PAUSE(timedelta(seconds=1.5))]
    s: Stream[int] = op.input("inp", flow, TestingSource(inp))
    keyed = op.key_on("key", s, lambda _: "ALL")
    clock: EventClock[int] = EventClock(
        lambda _: start, wait_for_system_duration=timedelta(0)
    )
    # The window stays open for most of the pause, so a worker that
    # spins while waiting for it to close shows up in CPU time.
    windower = TumblingWindower(length=timedelta(seconds=1.0), align_to=start)
    wo = win.collect_window("w", keyed, clock, windower)
    down = op.inspect(
        "record_time",
        op.key_rm("unkey", wo.down),
        lambda *_: emitted_at.append(time.monotonic()),
    )
    op.output("out", down, TestingSink(out))

    cpu_start = time.process_time()
    run_main(flow)
    finished_at = time.monotonic()
    cpu_used = time.process_time() - cpu_start

    assert out == [(0, [0])]
    # Emitted well before the pause ended and the input hit EOF.
    assert finished_at - emitted_at[0] > 0.3
    # And without spinning while waiting.
    assert cpu_used < 0.75
