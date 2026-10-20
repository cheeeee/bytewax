"""Render the recorded shortlist; never runs benchmarks or substitutes samples."""

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parent
receipt = json.loads((ROOT / "summary.json").read_text())
rows = receipt["summary"]
NAMES = {"main": "main", "pr": "PR #636"}
COLORS = {"main": "#667085", "pr": "#d97732"}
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
