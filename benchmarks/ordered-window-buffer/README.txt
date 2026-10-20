Ordered window buffer benchmark notes (2026-10-20)

Purpose: speed up ordered window processing by avoiding repeated scans of retained events and reducing temporary allocations, while preserving the existing windowing API and snapshots.

Algorithm and scope
The existing ordered path partitions the entire retained list on every batch/notification. This change starts with the list path and promotes at 1024 retained entries, then stores arrival-ordered tuples once in deque blocks of at most 1024 entries. Each block records minimum/maximum timestamp and whether arrivals are monotonic. Future blocks can be skipped, fully due blocks can be drained, and monotonic partial blocks can drain a prefix. Mixed partial blocks still scan their entries. The combined due entries are stably sorted before callbacks.
Adjacent surviving blocks are merged when they fit in one block, preventing one nearly empty block per far-future event. Every adjacent pair then contains more than 1024 entries, bounding block count by roughly twice the live entry count / 1024 plus one. Timestamp summaries are stored once per block, while each retained event has one arrival-ordered queue entry.
An empty due set costs O(1) after appending new arrivals if the global minimum is above the watermark. Otherwise metadata traversal is O(number of blocks), plus partial-block scanning and sorting due events. Broad disorder can still require O(retained events) scanning. Snapshot creation and an EOF drain still need linear work/storage. This is not a bounded-memory policy: a stalled watermark can retain an unbounded number of events.
Includes the window lookup/tumbling arithmetic and generator-allocation reductions from https://github.com/bytewax/bytewax/pull/621. That overlap is deliberate; this PR applies independently to main. It does not require #618 (Rust object ownership) or #619 (GIL/thread-state handling). Rust and the native extension are unchanged.

Scientific basis
Guido Moerkotte, Small Materialized Aggregates: A Light Weight Index Structure for Data Warehousing, VLDB 1998, sections 2.1-2.2: https://www.vldb.org/conf/1998/p476.pdf
The relevant principle is a per-block min/max summary that classifies blocks as all qualifying, none qualifying, or requiring inspection. This adapts the paper's per-block min/max principle to an in-memory event queue.

Method
Apple M5 (10 logical CPUs), macOS 26.7.1, CPython 3.12.13. Initial load averages and source/native hashes are in config.json. All variants used the same release native extension. No parallel heavy work was launched by this task; this is a shared laptop, not an isolated benchmark host.
This report contains 50 fresh-process microbenchmark samples for main, lookup (#621), and the candidate, selected from the recorded interleaved run. The reproduction shortlist has a hard 55-second deadline. No discarded warmups. Each ordinary case has two interleaved samples; stalled 1,000,000 has ONE sample per variant because main alone took 18.6 seconds. Values below are medians, not confidence intervals. Tiny-case differences are not evidence of speedups/regressions.
Input construction/imports are excluded from timed regions but included in peak RSS. Timing includes filling the queue and final EOF draining. Default batch is 1000. Stalled adds 100 idle notifications; moving uses timestamp-ordered arrivals and the indicated event-clock lag; shuffled randomizes each batch (seed 714); scattered drains globally interleaved timestamps in increments of 1000 after loading. Timestamp permutation multiplier is 7919. Digests match across variants for every case; counts and absence of late data are asserted.
raw.jsonl contains the selected variants with checkout-specific absolute source paths omitted; their measurements are unchanged. config.json pins the exact measured candidate commit, source/native hashes, and recorded harness version. Later commits update benchmark tooling and reports without changing production logic. The current shortlist compares main, this PR, and optionally lookup (#621). summary.json reports the sum of included sample wall times, not a new whole-suite measurement.

Microbenchmark medians (seconds / peak RSS MiB; n)
stalled, events=10, lag=0: main: 0.000154 / 30.20; n=2 | lookup: 0.000145 / 30.10; n=2 | candidate: 0.000163 / 30.26; n=2
stalled, events=100, lag=0: main: 0.000472 / 30.08; n=2 | lookup: 0.000433 / 30.06; n=2 | candidate: 0.000455 / 30.07; n=2
stalled, events=10000, lag=0: main: 0.035213 / 31.78; n=2 | lookup: 0.034739 / 31.67; n=2 | candidate: 0.004731 / 31.71; n=2
stalled, events=100000, lag=0: main: 0.457314 / 44.78; n=2 | lookup: 0.434500 / 44.78; n=2 | candidate: 0.050911 / 45.48; n=2
moving, events=100000, lag=0: main: 0.070681 / 35.50; n=2 | lookup: 0.044911 / 35.63; n=2 | candidate: 0.044563 / 35.59; n=2
moving, events=1100000, lag=3000: main: 0.887514 / 91.66; n=2 | lookup: 0.589954 / 91.59; n=2 | candidate: 0.527202 / 91.59; n=2
shuffled, events=200000, lag=100000: main: 0.626471 / 50.15; n=2 | lookup: 0.516574 / 49.84; n=2 | candidate: 0.119366 / 50.02; n=2
scattered, events=100000, lag=0: main: 0.399844 / 45.91; n=2 | lookup: 0.326342 / 44.62; n=2 | candidate: 0.242969 / 42.95; n=2
stalled, events=1000000, lag=0: main: 18.575318 / 195.50; n=1 | candidate: 0.530495 / 184.62; n=1

Public dataflow check
The public dataflow check contains 12 fresh-process samples and took 8.326 seconds. Single worker, one key, public input -> key_on -> fold_window -> sinks; cheap integer fold. Source/graph setup excluded from elapsed time, included in RSS. Two samples per scenario/variant; all output digests match. No artificial idle notifications in this dataflow check.
moving, 1100000 events, main: 1.096045 seconds / 95.48 MiB
moving, 1100000 events, window-before: 0.811787 seconds / 95.48 MiB
moving, 1100000 events, window-buffer: 0.717999 seconds / 95.51 MiB
stalled, 100000 events, main: 0.248684 seconds / 49.29 MiB
stalled, 100000 events, window-before: 0.205815 seconds / 48.69 MiB
stalled, 100000 events, window-buffer: 0.073170 seconds / 49.48 MiB

Limits and interpretation
The million-event stalled result is about 35x faster than main in a single measured run, with peak RSS of 184.6 MiB versus 195.5 MiB on main (about 5.6% lower). It is not a claim of a 35x production throughput improvement. The public moving dataflow improves about 1.53x versus main and 1.13x versus lookup alone.
With global timestamp disorder, this PR takes 0.243s versus 0.400s on main (about 1.65x faster), with peak RSS of 43.0 versus 45.9 MiB. This case is included to expose the cost of scanning partially due disordered blocks. Min/max summaries work best when events have temporal locality or the watermark stalls. No strict memory reduction is claimed for every small case; process RSS varies, and many small queues keep the existing list path.
No public signatures, operator graph IDs, callback order, timestamp tie order, late-event handling, notification selection, or recovery snapshot schema are changed. Notifications intentionally retain the legacy first-arrival rule. The new queue is internal and snapshots still store the arrival-ordered list.

Validation
Full Python suite: 301 passed, 18 skipped. mypy: 23 source files clean. Ruff and format checks clean on changed Python files. Vermin reports Python 3.8 compatibility. Public windowing signatures: 20 unchanged. Persisted SQLite recovery main -> this PR and this PR -> main: 5000 pending events, exact outputs and graph IDs equal continuous main. Differential tests additionally cover ties, unorderable payloads, lateness, snapshots, partial drains, unordered mode, and sparse-survivor compaction. Rust was not changed; its test suite was not rerun for this Python-only patch.
An action-only cProfile run on 200,000 moving events (lag 3000) reduces calls to the full-list partition helper from 201 in the #621 lookup baseline to 2 here. In this profile the remaining largest self-time functions are EventClock.on_item, on_batch, _handle_inserts, and window assignment. Profile timings are instrumented and excluded from benchmark claims.

Reproduction
Build a release extension for main and the candidate with the same Python and Rust toolchains; use the same environment/dependencies. Then from the candidate checkout:
  python examples/benchmark_ordered_shortlist.py --main /path/to/main --candidate /path/to/candidate --output /tmp/window-results
Optional --lookup /path/to/pr621 adds the published window-assignment baseline. The shortlist caps work at 55 seconds and records incomplete runs explicitly on slower machines.
Individual cases:
  PYTHONPATH=/path/to/checkout/pysrc python examples/benchmark_ordered_buffer.py --scenario stalled --events 1000000
  PYTHONPATH=/path/to/checkout/pysrc python examples/benchmark_ordered_buffer.py --scenario scattered --events 100000
  PYTHONPATH=/path/to/checkout/pysrc python examples/benchmark_ordered_dataflow.py --scenario moving --events 1100000 --lag 3000
  PYTHONPATH=/path/to/checkout/pysrc python examples/benchmark_ordered_dataflow.py --scenario stalled --events 100000 --lag 0
Run fresh processes in shuffled variant order. The optional --trace-memory microbenchmark flag enables tracemalloc and must be measured separately from uninstrumented timing.

Follow-up: filesink/README.txt records a separate public-dataflow comparison
with a real FileSink, including a control that writes 10,000 output records.
