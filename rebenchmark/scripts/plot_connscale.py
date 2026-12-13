#!/usr/bin/env python3
"""Plot connection-count scaling curves from connscale results.csv."""

import argparse
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

import analyze_connscale


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--run-dir", required=True)
    p.add_argument("--out", default="")
    return p.parse_args()


def group_median(rows):
    buckets = defaultdict(list)
    for row in rows:
        rate = analyze_connscale.number(row.get("offered_rate"))
        conns = analyze_connscale.number(row.get("conns"))
        if rate is None or conns is None:
            continue
        buckets[(rate, conns)].append(row)

    groups = []
    for (rate, conns), members in buckets.items():
        item = {"offered_rate": rate, "conns": conns}
        for field in ("goodput_qps", "lat_planned_p99_us",
                      "server_cpu_pct", "server_rss_mb",
                      "server_tcp_tx_queue_max_kb",
                      "client_cpu_util"):
            values = [analyze_connscale.number(row.get(field))
                      for row in members]
            values = [value for value in values if value is not None]
            item[field] = (
                statistics.median(values)
                if values else 0.0
            )
        groups.append(item)
    return groups


def save(fig, outdir, name):
    outdir.mkdir(parents=True, exist_ok=True)
    path = outdir / name
    fig.tight_layout()
    fig.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(fig)
    print(f"chart: {path}")


def style(ax, xlabel, ylabel, title):
    ax.set_xscale("log")
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(True, which="major", alpha=0.25)
    ax.grid(True, which="minor", alpha=0.10)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)


def main():
    args = parse_args()
    run_dir = Path(args.run_dir)
    outdir = Path(args.out) if args.out else (
        Path("rebenchmark/analysis") / run_dir.parent.name /
        "connscale_charts")
    rows = analyze_connscale.load_rows(run_dir)
    groups = group_median(rows)
    rates = sorted({item["offered_rate"] for item in groups})

    metrics = [
        ("goodput_qps", "Goodput (chunks/s)", "Goodput vs connections"),
        ("lat_planned_p99_us", "P99 planned RTT (us)",
         "P99 vs connections"),
        ("server_cpu_pct", "Server CPU (%)", "Server CPU vs connections"),
        ("server_rss_mb", "Server RSS (MB)", "RSS vs connections"),
        ("server_tcp_tx_queue_max_kb", "Kernel TCP tx queue max (KiB)",
         "TCP tx queue vs connections"),
        ("client_cpu_util", "Client CPU (cores / 5)",
         "Client CPU vs connections"),
    ]

    fig, axes = plt.subplots(2, 3, figsize=(14, 8))
    for ax, (field, ylabel, title) in zip(axes.flat, metrics):
        for rate in rates:
            members = sorted(
                (item for item in groups
                 if item["offered_rate"] == rate),
                key=lambda item: item["conns"])
            if not members:
                continue
            ax.plot([item["conns"] for item in members],
                    [item[field] for item in members],
                    marker="o", label=f"{int(rate // 1000)}K")
        style(ax, "connections (log)", ylabel, title)
    axes[0, 0].legend(title="offered rate", fontsize=8)
    save(fig, outdir, "00_connscale_overview.png")


if __name__ == "__main__":
    main()