"""Render the recorded shortlist; never runs benchmarks or substitutes samples."""

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parent
receipt = json.loads((ROOT / "plot-summary.json").read_text())
rows = receipt["summary"]
NAMES = {"main": "main", "pr": "PR #636", "candidate": "PR #636 + count slices"}
COLORS = {"main": "#667085", "pr": "#d97732", "candidate": "#047e82"}
plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "font.size": 10,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.titleweight": "bold",
        "figure.facecolor": "#fafbfc",
        "axes.facecolor": "#fafbfc",
        "savefig.facecolor": "#fafbfc",
    }
)


def get(**filters):
    """Select exactly one recorded scenario and variant."""
    matches = [r for r in rows if all(r.get(k) == v for k, v in filters.items())]
    assert len(matches) == 1, filters
    return matches[0]


def save(fig, name):
    """Save each figure in raster and vector formats."""
    fig.savefig(ROOT / (name + ".png"), dpi=170, bbox_inches="tight")
    fig.savefig(ROOT / (name + ".svg"), bbox_inches="tight")
    fig.savefig(ROOT / (name + ".pdf"), bbox_inches="tight")
    plt.close(fig)


fig, axes = plt.subplots(2, 2, figsize=(13, 9))
fig.suptitle(
    "count_window: batch-local reuse on top of PR #636",
    fontsize=19,
    fontweight="bold",
    y=0.99,
)
sizes = [10, 100, 10000, 100000, 1000000]
series = {
    v: [
        get(family="count", scenario="dense", sink="disk", events=n, variant=v)
        for n in sizes
    ]
    for v in NAMES
}
ax = axes[0, 0]
for variant, samples in series.items():
    ax.plot(
        sizes,
        [r["seconds"] * 1000 for r in samples],
        "o-",
        color=COLORS[variant],
        label=NAMES[variant],
        lw=2,
    )
ax.set(
    xscale="log",
    yscale="log",
    xlabel="Input events",
    ylabel="run_main time, ms",
    title="Public Python dataflow → FileSink",
)
ax.set_xticks(sizes, ["10", "100", "10k", "100k", "1M"])
ax.grid(alpha=0.18, which="major")
ax.legend(fontsize=9)

ax = axes[0, 1]
for baseline in ("main", "pr"):
    ratios = [
        b["seconds"] / c["seconds"]
        for b, c in zip(series[baseline], series["candidate"])
    ]
    ax.plot(
        sizes,
        ratios,
        "o-",
        color=COLORS[baseline],
        label="Relative to " + NAMES[baseline],
        lw=2,
    )
    ax.annotate(
        f"{ratios[-1]:.1f}×",
        (sizes[-1], ratios[-1]),
        xytext=(-8, 6),
        textcoords="offset points",
        ha="right",
        fontweight="bold",
        color=COLORS[baseline],
    )
ax.axhline(10, color="#b42318", linestyle="--", linewidth=1, label="10×")
ax.set(
    xscale="log",
    xlabel="Input events",
    ylabel="Speedup, ×",
    title="Where speedup exceeds 10×",
)
ax.set_xticks(sizes, ["10", "100", "10k", "100k", "1M"])
ax.grid(alpha=0.18)
ax.legend(fontsize=9)

ax = axes[1, 0]
width = 0.24
for index, variant in enumerate(NAMES):
    values = [
        get(
            family="count", scenario="dense", sink=sink, events=100000, variant=variant
        )["seconds"]
        for sink in ("disk", "kafka")
    ]
    bars = ax.bar(
        np.arange(2) + (index - 1) * width,
        values,
        width=width,
        color=COLORS[variant],
        label=NAMES[variant],
    )
    ax.bar_label(bars, labels=[f"{v:.3f}" for v in values], fontsize=9, padding=3)
ax.set_xticks([0, 1], ["FileSink: flush + fsync", "KafkaSink: acks=all + flush"])
ax.set(ylabel="run_main time, s", title="100k input events → 199 output messages")
ax.set_ylim(0, ax.get_ylim()[1] * 1.18)
ax.grid(axis="y", alpha=0.18)

ax = axes[1, 1]
for variant, samples in series.items():
    ax.plot(
        sizes, [r["peak_rss_mib"] for r in samples], "o-", color=COLORS[variant], lw=2
    )
ax.set(
    xscale="log",
    xlabel="Input events",
    ylabel="Python peak RSS, MiB",
    title="Memory: FileSink, including prepared input",
)
ax.set_xticks(sizes, ["10", "100", "10k", "100k", "1M"])
ax.set_ylim(bottom=0)
ax.grid(alpha=0.18)
fig.tight_layout(rect=(0, 0.07, 1, 0.955), h_pad=3, w_pad=3)
fig.text(
    0.02,
    0.025,
    "1 worker, 1 key, 100 overlapping windows, batch=1000. "
    "FileSink: n=2 at 10/100/10k; otherwise n=1. Kafka: n=2.\n"
    "Short screening: small differences are inconclusive. "
    "Kafka uses one local broker; its memory is excluded from RSS.",
    fontsize=10,
    color="#475467",
)
save(fig, "count-comparison")

fig, axes = plt.subplots(1, 2, figsize=(13, 5.4))
fig.suptitle(
    "PR #636: public dataflow with a real FileSink", fontsize=18, fontweight="bold"
)
cases = [
    ("moving", 1100000, 86400000000),
    ("stalled", 100000, 86400000000),
    ("moving", 100000, 10),
]
labels = [
    "Moving watermark\n1.1M events → 1 record",
    "Stalled watermark\n100k events → 1 record",
    "Frequent output\n100k events → 10k records",
]
for index, variant in enumerate(("main", "pr")):
    selected = [
        get(family="ordered", scenario=s, events=n, window_us=w, variant=variant)
        for s, n, w in cases
    ]
    for ax, metric in zip(axes, ("seconds", "peak_rss_mib")):
        values = [r[metric] for r in selected]
        bars = ax.bar(
            np.arange(3) + (index - 0.5) * 0.34,
            values,
            width=0.34,
            color=COLORS[variant],
            label=NAMES[variant],
        )
        ax.bar_label(
            bars,
            labels=[f"{v:.3f}" if metric == "seconds" else f"{v:.1f}" for v in values],
            fontsize=9,
            padding=3,
        )
        ax.set_xticks(np.arange(3), labels, fontsize=9)
        ax.grid(axis="y", alpha=0.18)
        ax.set_ylim(0, ax.get_ylim()[1] * 1.1)
axes[0].set(ylabel="run_main time, s", title="Runtime, windowing, writes and fsync")
axes[1].set(ylabel="Python peak RSS, MiB", title="Memory, including prepared input")
axes[0].legend()
fig.tight_layout(rect=(0, 0.12, 1, 0.91), w_pad=3)
fig.text(
    0.02,
    0.035,
    "One fresh process per variant and scenario. "
    "One worker, one key, ordinary fold_window.\n"
    "First two cases repeat the original workload; "
    "the third writes 10k records. "
    "File readback verifies output after timing.",
    fontsize=10,
    color="#475467",
)
save(fig, "pr636-filesink")
fig, ax = plt.subplots(figsize=(10, 4.5))
controls = [
    ("shuffled", 10000, "Shuffled timestamps / 10k"),
    ("tumbling", 100000, "Tumbling windows / 100k"),
    ("many_keys", 100000, "1,000 keys / 100k"),
    ("sparse", 10000, "Sparse timestamps, overlap=2 / 10k"),
]
ratios = []
for scenario, n, _ in controls:
    baseline = get(
        family="count", scenario=scenario, events=n, sink="disk", variant="pr"
    )
    candidate = get(
        family="count", scenario=scenario, events=n, sink="disk", variant="candidate"
    )
    ratios.append(baseline["seconds"] / candidate["seconds"])
bars = ax.barh(
    np.arange(len(controls)),
    ratios,
    color=["#047e82" if r >= 1 else "#b42318" for r in ratios],
    height=0.6,
)
ax.bar_label(bars, labels=[f"{r:.2f}×" for r in ratios], padding=5)
ax.axvline(1, color="#475467", linestyle="--", lw=1)
ax.set_yticks(np.arange(len(controls)), [label for _, _, label in controls])
ax.invert_yaxis()
ax.set(
    xlabel="PR #636 time / candidate time: above 1 means faster",
    title="FileSink controls: gains depend on the workload",
    xlim=(0, max(ratios) * 1.17),
)
ax.grid(axis="x", alpha=0.18)
fig.tight_layout(rect=(0, 0.10, 1, 1))
fig.text(
    0.02,
    0.025,
    "Sparse: n=3 per compared variant; many keys: n=2; others: n=1. "
    "All samples retained.",
    fontsize=9,
    color="#475467",
)
save(fig, "count-controls")
print("Rendered count-comparison, pr636-filesink, count-controls (PNG, SVG, PDF)")
