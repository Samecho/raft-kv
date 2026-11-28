import argparse
import json
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def plot(report, path):
    one = [row for row in report["benchmark"] if row["nodes"] == 1]
    three = [row for row in report["benchmark"] if row["nodes"] == 3]
    faults = report["faults"]
    panels = [
        ("Write throughput", "Acknowledged puts / s", ["1 node", "3 nodes"],
         [[row["ops_per_second"] for row in group] for group in (one, three)]),
        ("Write latency", "p99 per run (ms)", ["1 node", "3 nodes"],
         [[row["p99_ms"] for row in group] for group in (one, three)]),
        ("First write after a failure", "Time to acknowledgment (ms)", ["Leader killed", "Leader isolated"],
         [[row[key] for row in faults] for key in ("leader_kill_ms", "partition_until_write_ms")]),
    ]
    fig, plots = plt.subplots(1, 3, figsize=(10, 3.2), layout="constrained")
    for ax, (title, units, labels, groups) in zip(plots, panels):
        for x, values in enumerate(groups):
            jitter = [(i - (len(values) - 1) / 2) * 0.06 for i in range(len(values))]
            ax.scatter([x + dx for dx in jitter], values, color="#237d92", zorder=3)
            ax.hlines(median(values), x - 0.21, x + 0.21, color="#172a3a", zorder=4)
        ax.set_title(title, loc="left", fontweight="medium")
        ax.set_ylabel(units)
        ax.set_xticks(range(len(labels)), labels)
        ax.set_xlim(-0.45, 1.45)
        ax.spines[["top", "right"]].set_visible(False)
        ax.grid(axis="y", alpha=0.25)
    plots[1].set_yscale("log")
    fig.savefig(path, dpi=160)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("results", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    plot(json.loads(args.results.read_text()), args.output)


if __name__ == "__main__":
    main()
