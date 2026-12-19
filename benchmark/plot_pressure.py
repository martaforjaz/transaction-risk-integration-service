"""Render sampled consumer lag from the paired 100,000-ID tests."""
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import StrMethodFormatter

HERE = Path(__file__).resolve().parent


def read(name):
    return json.loads((HERE / name).read_text(encoding="utf-8"))


if __name__ == "__main__":
    rows = read("pressure.json")
    if [item.get("max_outstanding") for item in rows] != [None, 128]:
        raise ValueError("Expected unbounded and bounded measurements")
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8), dpi=150)
    fig.subplots_adjust(left=0.075, right=0.97, bottom=0.23, top=0.71, wspace=0.21)
    ink, muted = "#122840", "#496075"
    fig.text(0.055, 0.90, "How much work was waiting in Kafka?", size=18, weight="bold", color=ink)
    fig.text(0.055, 0.83, "100,000 transactions per run   /   32 HTTP clients   /   8 Kafka consumers",
             size=11, color=muted)
    for index, (ax, title) in enumerate(zip(axes, ["Unbounded submissions", "Client limits outstanding requests"])):
        ax.set_title(title, loc="left", color=ink, weight="bold", pad=10, fontsize=12)
        item = rows[index]
        window = item.get("max_outstanding")
        series = item["samples"]
        label = f"Limit {window}" if window else "Unbounded"
        ax.plot([s["at_s"] for s in series], [s["lag"] for s in series], ".-",
                label=label, lw=2, color=["#105CB0", "#AD481E"][index])
        ax.spines[:].set_visible(False)
        ax.grid(axis="y", lw=0.8, color="#DFE6EE")
        ax.set_axisbelow(True)
        ax.set_xlim(left=0)
        ax.set_ylim(bottom=0)
        ax.tick_params(length=0, colors=muted, pad=6)
        ax.yaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
        ax.set_xlabel("Elapsed seconds", color=muted, labelpad=6)
        ax.legend(loc="upper right", frameon=True, framealpha=0.94, edgecolor="none")
    fig.text(0.055, 0.035, "Vertical axes use different scales. Each point is the sum of Kafka offset lag across eight partitions.",
             color=muted, fontsize=10)
    fig.savefig(HERE / "pressure.png", facecolor="white")
