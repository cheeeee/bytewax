"""One count-window workload, using the public Python API and real sinks.

Example::

    python examples/benchmark_count_slices.py --events 100000 --sink disk \
        --output /tmp/counts.jsonl

Kafka requires a pre-created, empty, one-partition topic. Broker creation and
readback verification are outside the timer; producer connection, delivery
flushes, and shutdown are inside run_main. FileSink includes its normal fsync.
"""

import argparse
import hashlib
import json
import random
import resource
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import bytewax._bytewax as native
import bytewax.operators as op
import bytewax.operators.windowing as win
from bytewax.connectors.files import FileSink
from bytewax.dataflow import Dataflow
from bytewax.testing import TestingSink, TestingSource, run_main

ORIGIN = datetime(2024, 1, 1, tzinfo=timezone.utc)


def kafka_readback(brokers, topic):
    from confluent_kafka import Consumer, KafkaError, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": brokers,
            "group.id": topic + "-verify",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
        }
    )
    consumer.assign([TopicPartition(topic, 0, 0)])
    rows = []
    deadline = time.monotonic() + 10
    try:
        while time.monotonic() < deadline:
            message = consumer.poll(0.2)
            if message is None:
                continue
            error = message.error()
            if error:
                if error.code() == KafkaError._PARTITION_EOF:
                    return rows
                raise RuntimeError(str(error))
            rows.append(message.value().decode())
    finally:
        consumer.close()
    msg = "Kafka readback did not reach partition EOF"
    raise RuntimeError(msg)


def run(args):
    setup_start = time.perf_counter()
    overlap = {
        "dense": 100,
        "shuffled": 100,
        "many_keys": 10,
        "sparse": 2,
        "tumbling": 1,
    }[args.scenario]
    keys = 1000 if args.scenario == "many_keys" else 1
    spacing_ms = 1000 if args.scenario == "sparse" else 1
    data = [
        (str(i % keys), ORIGIN + timedelta(milliseconds=i * spacing_ms))
        for i in range(args.events)
    ]
    if args.scenario == "shuffled":
        random.Random(714).shuffle(data)
    clock = win.EventClock(
        lambda value: value[1],
        timedelta(days=1) if args.scenario == "shuffled" else timedelta(0),
        now_getter=lambda: ORIGIN,
        to_system_utc=lambda _: None,
    )
    windower = win.SlidingWindower(
        timedelta(seconds=overlap), timedelta(seconds=1), ORIGIN
    )
    result, late, metadata = [], [], []
    if args.sink == "micro":
        # Direct operator logic, excluding runtime, routing, and external I/O.
        builder = lambda state: win._FoldWindowLogic(
            lambda count, _: count + 1,
            lambda a, b: a + b,
            0 if state is None else state,
        )
        kind = win._WindowLogic
        if overlap > 1 and hasattr(win, "_CountWindowOperatorLogic"):
            kind = win._CountWindowOperatorLogic
            builder = win._CountWindowBuilder()
        logic = kind(clock.build(None), windower.build(None), builder, False)

        def action():
            for start in range(0, len(data), 1000):
                result.extend(logic.on_batch(data[start : start + 1000])[0])
            result.extend(logic.on_eof()[0])

    else:
        flow = Dataflow("count_benchmark")
        up = op.input("input", flow, TestingSource(data, batch_size=1000))
        counted = win.count_window("count", up, clock, windower, lambda value: value[0])
        op.output("late", counted.late, TestingSink(late))
        op.output("meta", counted.meta, TestingSink(metadata))
        encoded = op.map(
            "encode",
            counted.down,
            lambda item: json.dumps(
                [item[0], item[1][0], item[1][1]], separators=(",", ":")
            ),
        )
        if args.sink == "disk":
            args.output.parent.mkdir(parents=True, exist_ok=True)
            file_rows = op.key_on("file_key", encoded, lambda _: "one")
            op.output("sink", file_rows, FileSink(args.output))
        elif args.sink == "kafka":
            from bytewax.connectors.kafka import KafkaSink, KafkaSinkMessage

            messages = op.map(
                "message", encoded, lambda value: KafkaSinkMessage(None, value.encode())
            )
            op.output(
                "sink",
                messages,
                KafkaSink(
                    [args.brokers],
                    args.topic,
                    add_config={
                        "acks": "all",
                        "enable.idempotence": "true",
                        "linger.ms": "0",
                        "message.timeout.ms": "10000",
                    },
                ),
            )
        else:
            op.output("sink", encoded, TestingSink(result))

        def action():
            run_main(flow)

    setup_seconds = time.perf_counter() - setup_start
    start = time.perf_counter()
    action()
    seconds = time.perf_counter() - start
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if args.sink == "disk":
        result = args.output.read_text().splitlines()
    elif args.sink == "kafka":
        result = kafka_readback(args.brokers, args.topic)
    if args.sink == "micro":
        counts = [value for _, tag, value in result if tag == "E"]
        outputs = len(counts)
        assert sum(counts) == args.events * overlap
        assert not any(tag == "L" for _, tag, _ in result)
        byte_count = None
        payload = repr(result)
    else:
        assert not late
        assert len(result) == len(metadata)
        assert sum(json.loads(row)[2] for row in result) == args.events * overlap
        outputs = len(result)
        byte_count = sum(len(row.encode()) for row in result)
        payload = repr((result, metadata, late))
    return {
        "events": args.events,
        "scenario": args.scenario,
        "sink": args.sink,
        "overlap": overlap,
        "keys": keys,
        "batch_size": 1000,
        "seconds": seconds,
        "setup_seconds": setup_seconds,
        "peak_rss_mib": rss / (1024 * 1024),
        "output_messages": outputs,
        "output_payload_bytes": byte_count,
        "digest": hashlib.sha256(payload.encode()).hexdigest(),
        "windowing": str(Path(win.__file__).resolve()),
        "native": str(Path(native.__file__).resolve()),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=100000)
    parser.add_argument(
        "--scenario",
        choices=("dense", "many_keys", "sparse", "tumbling", "shuffled"),
        default="dense",
    )
    parser.add_argument(
        "--sink", choices=("disk", "kafka", "memory", "micro"), default="disk"
    )
    parser.add_argument("--output", type=Path)
    parser.add_argument("--brokers", default="127.0.0.1:19092")
    parser.add_argument("--topic")
    args = parser.parse_args()
    if args.events <= 0:
        parser.error("--events must be positive")
    if args.sink == "disk" and args.output is None:
        parser.error("disk sink needs --output")
    if args.sink == "kafka" and not args.topic:
        parser.error("Kafka sink needs a pre-created empty --topic")
    print(json.dumps(run(args)))
