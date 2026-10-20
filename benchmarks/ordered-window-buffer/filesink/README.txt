PR #636: PUBLIC DATAFLOW WITH FILESINK — 2026-10-20

This follow-up measures the queue implementation already in PR #636 through
ordinary input -> key_on -> fold_window -> JSON -> FileSink operators.
The production queue code is unchanged from the measured commit. These are
new FileSink measurements, separate from the earlier in-memory sink results.

scenario | input events | output records | main s | PR636 s | speedup | main/PR RSS MiB
moving, 1-day window | 1100000 | 1 | 1.080188 | 0.697443 | 1.55x | 95.84/95.91
stalled, 1-day window | 100000 | 1 | 0.264221 | 0.076358 | 3.46x | 50.39/49.95
moving, 10-microsecond windows | 100000 | 10000 | 0.133013 | 0.102275 | 1.30x | 46.56/46.45

One sample per variant and scenario: descriptive screening, not confidence
intervals. The first two cases reproduce the original public workload but
write a real file; they emit only one record. The third exercises frequent
output with 10,000 records. Moving watermark lag is 3,000 microseconds.
Stalled drains at EOF without artificial idle notifications. These runs
do not establish a material reduction in process memory.

Environment and timer
Apple M5, macOS 26.7.1 arm64, CPython 3.12.13; one worker, one key, batches
of 1,000 events. Same release native extension for both variants. Fresh
processes with interleaved variants; no discarded warmups. Shared laptop.
The timer covers run_main: source reading, windowing, JSON serialization,
file writes, unmodified FileSink flush + os.fsync, and close. Input creation
and graph setup are outside the timer. Peak RSS is sampled before readback
and includes prepared input objects. The complete file is read back after
timing to check counts, metadata and exact output digests across variants.

Provenance
main: 9b2e149d05f82360f1e51f7c44b5fa02c63df317
PR636: 2dff042670b02804508e1ea05e961c900fc2d556
config.json records windowing/native/script SHA256 hashes and the six cases.
raw.jsonl preserves all six ordered FileSink samples from the shared
48-sample shortlist. That entire shortlist took 48.895 seconds, including
unrelated count-window experiments; this subset was not separately timed.
summary.json contains these six samples only. Original in-memory and queue
results remain in the parent directory and are not combined with this run.

Reproduce
Use the same release extension and Python interpreter for both checkouts.
The benchmark script in this PR can load either checkout through PYTHONPATH;
replace /path/to/pr636, /path/to/main, and /path/to/venv/bin/python below.
Run each command once with main and once with PR636, using a fresh process
and a unique output path each time. Repeat for stronger statistical evidence.

PYTHONPATH=/path/to/main/pysrc /path/to/venv/bin/python /path/to/pr636/examples/benchmark_ordered_dataflow.py --scenario moving --events 1100000 --lag 3000 --window-us 86400000000 --sink disk --output /tmp/main-moving.jsonl
PYTHONPATH=/path/to/main/pysrc /path/to/venv/bin/python /path/to/pr636/examples/benchmark_ordered_dataflow.py --scenario stalled --events 100000 --lag 0 --window-us 86400000000 --sink disk --output /tmp/main-stalled.jsonl
PYTHONPATH=/path/to/main/pysrc /path/to/venv/bin/python /path/to/pr636/examples/benchmark_ordered_dataflow.py --scenario moving --events 100000 --lag 3000 --window-us 10 --sink disk --output /tmp/main-frequent.jsonl

Regenerate PNG/SVG/PDF from saved results (requires matplotlib and numpy):
python benchmarks/ordered-window-buffer/filesink/plot_results.py
