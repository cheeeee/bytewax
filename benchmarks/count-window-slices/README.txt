COUNT WINDOW SLICES AND PR #636 FILESINK COMPARISON — 2026-10-20

Outcome
The separate count specialization exceeds 10x versus PR #636 on dense overlapping windows through the public Python dataflow API, with real FileSink and KafkaSink. This does not apply to every workload: sparse overlap=2 is slower, and many keys erase the benefit. The candidate is a separate draft proposal built on PR #636, not part of PR #636 itself. Against main, its diff includes that prerequisite; compare the two PR branches for the incremental count changes. A fallback for workloads with little reuse remains necessary before promoting this draft for merge.

Implementation
Only the exact built-in SlidingWindower with overlapping windows and the built-in count use the specialization. Events with the same first/last window IDs share one count inside each batch and key. The resulting partial count updates each window once. Ordinary user fold callbacks, custom windowers, and ordered window buffering retain their original paths. Public graph IDs and snapshot schema are unchanged. No Rust/GIL changes.
Time slices include both opening and closing boundaries, supporting lengths not divisible by the offset. A dictionary preserves first-occurrence order. Temporary memory is proportional to distinct slices within one batch; this is not a general retained-state memory reduction.
Scientific basis: batch-local adaptation of pane/subaggregate reuse from No Pane, No Gain (SIGMOD Record 2005): https://sigmodrecord.org/?download_id=5003&smd_process_download=1 . This implementation shares counts within a batch, rather than retaining shared panes across batches.

Provenance
main: 9b2e149d05f82360f1e51f7c44b5fa02c63df317; windowing SHA256 671cf16917f4b7105cde9be8f70b38c0f98eb38f4177f14544bd33f6d536eebe; native SHA256 699ce3e04e5e82ebf4f2bb80183d73b41c811bc022b57901fd6fcee311af72ab
pr: 2dff042670b02804508e1ea05e961c900fc2d556; windowing SHA256 a64f705b71c2579a9ba35bf540f3e5068a3983400b0d923fd4260af16544c650; native SHA256 699ce3e04e5e82ebf4f2bb80183d73b41c811bc022b57901fd6fcee311af72ab
candidate: ea355a1261c209c4ca87a7810bb0ebdf79aca9db; windowing SHA256 1d9dae9a5c6a074bfe6ffffff3cd13168714cf44231990c6e3250aac43d3378a; native SHA256 699ce3e04e5e82ebf4f2bb80183d73b41c811bc022b57901fd6fcee311af72ab

Method
macOS-26.7.1-arm64-arm-64bit
3.12.13 (main, Mar 25 2026, 03:16:06) [Clang 22.1.1 ]
All variants use the same release native binary. One worker, batch=1000. Fresh process for every sample; variant order interleaved. No discarded warmups. Host was not isolated from other applications.
Input creation and graph setup are outside the action timer, but inside sample wall time and Python RSS. The action timer measures run_main, including source reading, windowing, serialization, sink writes, flush and close. FileSink uses its unmodified flush and os.fsync. Readback and output verification happen after the action timer. Peak RSS is captured before readback and includes prepared input objects.
The original shortlist completed 48/48 samples in 48.895 s under a 55 s cap. A targeted confirmation of sparse/many-key/Kafka results completed 9/9 samples in 9.690 s under a 10 s cap. Total benchmark-process wall time: 58.585 s. Broker/topic setup, tests, and chart rendering are separate. Both raw files retain all samples; plot-summary.json combines them without filtering.
Dense FileSink cases 10, 100, 10000 have n=2; 100000 and 1000000 have n=1. Kafka n=2 per variant. Sparse PR/candidate n=3, main n=1; many-key PR/candidate n=2, main n=1. Other controls and PR636 FileSink runs n=1. Medians are descriptive screening results, not confidence intervals. Small startup-scale changes are noise-sensitive.

Kafka environment
Apache Kafka 4.3.1 in an isolated Docker container, one combined KRaft broker/controller, one topic partition and replication factor 1. Client confluent-kafka/librdkafka 2.3.0. acks=all, enable.idempotence=true, linger.ms=0, message.timeout.ms=10000. Each sample uses an empty unique topic. The producer is built inside run_main; flush and close are timed. An independent consumer reads back the topic to EOF and checks exact output/digest after timing. This is local-broker end-to-end latency, not a production Kafka cluster throughput measurement.
Kafka process memory is NOT included in Python RSS. Container memory was about 357 MiB before the shortlist and 499 MiB after confirmation. Broker/topic startup is excluded. The experiment container is stopped after collecting results.

Dense count_window through FileSink: 1 key, length=100 s, slide=1 s, events every 1 ms
events | main s | PR636 s | count candidate s | speedup vs PR | speedup vs main | output records
10 | 0.002058 | 0.002150 | 0.001198 | 1.79x | 1.72x | 100
100 | 0.003175 | 0.002121 | 0.001326 | 1.60x | 2.39x | 100
10000 | 0.184439 | 0.087865 | 0.008153 | 10.78x | 22.62x | 109
100000 | 1.769941 | 0.807117 | 0.068572 | 11.77x | 25.81x | 199
1000000 | 18.414658 | 8.587250 | 0.694331 | 12.37x | 26.52x | 1099

Dense count_window through KafkaSink: 100000 input events -> 199 output messages, n=2
main: median 2.985725 s; range 2.919659..3.051792; Python peak RSS 59.55 MiB
pr: median 1.997789 s; range 1.953422..2.042157; Python peak RSS 59.61 MiB
candidate: median 0.154202 s; range 0.140839..0.167565; Python peak RSS 59.10 MiB

Isolated operator logic: 10000 dense events; no runtime or sink
main: 0.179587 s
pr: 0.083746 s
candidate: 0.004341 s

Controls with FileSink (candidate compared with PR636)
many_keys, 100000 input events -> 109000 records: 0.782035 -> 0.823268 s; runtime change +5.3%; Python RSS 125.88 -> 125.93 MiB
sparse, 10000 input events -> 10001 records: 0.044682 -> 0.051722 s; runtime change +15.8%; Python RSS 43.06 -> 43.22 MiB
tumbling, 100000 input events -> 100 records: 0.065033 -> 0.064825 s; runtime change -0.3%; Python RSS 50.88 -> 50.92 MiB
shuffled, 10000 input events -> 109 records: 0.089868 -> 0.010344 s; runtime change -88.5%; Python RSS 36.20 -> 36.38 MiB
many_keys: 1000 keys, overlap 10, one item per key per batch. sparse: one event per second, overlap 2, distinct slices. tumbling: length=slide=1 s, generic path. shuffled: global deterministic permutation, overlap 100, 1-day allowed delay.
Sparse time ranges: PR636 0.0446..0.0543 s, candidate 0.0512..0.0606 s. All three adjacent candidate/reference comparisons were slower for candidate, though the ranges overlap. More repetitions would be needed for a precise effect estimate. Do not claim a universal speedup. A selective fallback for poor slice reuse is a follow-up, not implemented in these measurements.

PR636 remeasurement through public fold_window + FileSink
scenario | events | output records | main s | PR636 s | speedup | main/PR Python RSS MiB
moving (window_us=86400000000) | 1100000 | 1 | 1.080188 | 0.697443 | 1.55x | 95.84/95.91
stalled (window_us=86400000000) | 100000 | 1 | 0.264221 | 0.076358 | 3.46x | 50.39/49.95
moving (window_us=10) | 100000 | 10000 | 0.133013 | 0.102275 | 1.30x | 46.56/46.45
The first two reproduce the original single-window workload, now writing a real file; they produce only one record. The third uses 10-microsecond windows and writes 10000 records. The moving lag is 3000 microseconds. Stalled drains at EOF with no artificial idle notifications.

Validation
322 Python tests passed, 18 Kafka integration tests skipped in the ordinary suite. The real Kafka benchmark is a separate delivery/readback check, not a claim that those skipped integration tests ran. mypy clean for 22 source files; Ruff/format clean; production code remains Python 3.8 compatible. All 20 public function/class signatures match main. SQLite recovery main -> candidate and candidate -> main with 5000 input events at the recovery boundary: exact outputs and graph IDs match continuous main. Unit tests cover timestamp ties, negatives, non-divisible boundaries, late events, custom windower callbacks, batch sizes 1/2/200, and snapshot roundtrips.

Artifacts
raw.jsonl: first 48 samples. confirmation.jsonl: 9 extra targeted samples. config.json: source/native fingerprints and original plan. summary.json: original shortlist. plot-summary.json: all retained results. plot_results.py: plots from saved data. PNG/SVG/PDF versions of count-comparison, pr636-filesink, count-controls.

Reproduction from the count-slices worktree (prepare a local Kafka broker first)
PYTHONPATH=pysrc ../venv/bin/python examples/benchmark_count_slices.py --events 1000000 --sink disk --output /tmp/count-output.jsonl
../venv/bin/python examples/benchmark_count_shortlist.py --main /path/to/main --pr /path/to/pr636 --candidate /path/to/count-slices --brokers 127.0.0.1:39192 --output /tmp/new-count-results
omit --brokers to run the same shortlist without Kafka. Supply the same release native binary and interpreter for all variants. A timeout is marked incomplete, never reported as a measurement.
