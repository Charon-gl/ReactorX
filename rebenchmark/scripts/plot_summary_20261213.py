#!/usr/bin/env python3
"""Generate charts for the 2026-12-13 campaign and flamegraph summary.

The formal validity is read from the runner's ``valid`` column.  This is
intentional: ``analyze.py`` has an older client-CPU rule that produces a
different count (97/61) from the campaign's official 124/34.
"""

import argparse
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
CAMPAIGN = ROOT / "rebenchmark/data/20261213_000750"
BOUNDARY = ROOT / "rebenchmark/data/20261213_120656/server_boundary"
DEFAULT_OUT = ROOT / "rebenchmark/docs/figures/20261213_summary"

PHASES = ("A1", "A2", "A3", "B1", "B2")
PAYLOADS = (11, 16384, 65536)
PAYLOAD_LABEL = {11: "11 B", 16384: "16 KiB", 65536: "64 KiB"}
MODEL_COLOR = {"sync": "#1f77b4", "async": "#ff7f0e"}


def load_csv(path):
    df = pd.read_csv(path)
    df["valid_bool"] = df["valid"].astype(str).str.lower().eq("true")
    return df


def save(fig, outdir, name):
    outdir.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    path = outdir / name
    fig.savefig(path, dpi=160)
    plt.close(fig)
    print(f"chart: {path}")


def style_axis(ax):
    ax.grid(True, which="major", alpha=0.25)
    ax.grid(True, which="minor", alpha=0.10)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)


def chart_validity(df, outdir):
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    valid = [int(((df.phase == p) & df.valid_bool).sum()) for p in PHASES]
    invalid = [int(((df.phase == p) & ~df.valid_bool).sum()) for p in PHASES]
    x = np.arange(len(PHASES))
    axes[0].bar(x, valid, label="valid", color="#2ca02c")
    axes[0].bar(x, invalid, bottom=valid, label="invalid", color="#d62728")
    for i, (v, n) in enumerate(zip(valid, invalid)):
        axes[0].text(i, v + n + 0.6, f"{v}/{v + n}", ha="center", fontsize=8)
    axes[0].set_xticks(x, PHASES)
    axes[0].set_ylabel("cases")
    axes[0].set_title("Validity by phase (158 cases)")
    axes[0].legend(fontsize=8)
    style_axis(axes[0])

    invalid_df = df[~df.valid_bool]
    bins = [0.0, 0.90, 0.95, 0.99, 1.001]
    labels = ["<0.90", "0.90-0.95", "0.95-0.99", ">=0.99"]
    counts = pd.cut(invalid_df["client_cpu_util"], bins=bins,
                    labels=labels, right=False).value_counts().reindex(labels)
    axes[1].barh(labels, counts.fillna(0).values, color="#d62728")
    for i, value in enumerate(counts.fillna(0).values):
        axes[1].text(value + 0.3, i, str(int(value)), va="center", fontsize=8)
    axes[1].set_xlabel("invalid cases")
    axes[1].set_title("Invalid cases by client CPU")
    style_axis(axes[1])
    save(fig, outdir, "01_validity.png")


def chart_raw_saturation(df, outdir):
    a2 = df[(df.phase == "A2") & (df.group == "raw_saturation")]
    fig, axes = plt.subplots(1, 3, figsize=(14, 4))
    for ax, payload in zip(axes, PAYLOADS):
        sub = a2[a2.payload == payload]
        for model in ("sync", "async"):
            m = sub[sub.model == model].sort_values("offered_rate")
            if m.empty:
                continue
            ax.plot(m.offered_rate / 1000, m.goodput_qps / 1000,
                    marker="o", linewidth=1.6, color=MODEL_COLOR[model],
                    label=model)
            bad = m[~m.valid_bool]
            ax.scatter(bad.offered_rate / 1000, bad.goodput_qps / 1000,
                       marker="x", s=48, color="#d62728", zorder=3)
        lo = max(1.0, sub.offered_rate.min() / 1000)
        hi = sub.offered_rate.max() / 1000
        ax.plot([lo, hi], [lo, hi], linestyle="--", linewidth=1,
                color="#777777", label="offered = achieved")
        ax.set_title(f"Raw {PAYLOAD_LABEL[payload]}")
        ax.set_xlabel("offered rate (K QPS)")
        ax.set_ylabel("goodput (K QPS)")
        if payload == 11:
            ax.text(0.03, 0.96, "sync/async overlap\nat K-QPS resolution",
                    transform=ax.transAxes, fontsize=7, va="top")
        ax.legend(fontsize=7)
        style_axis(ax)
    save(fig, outdir, "02_raw_goodput_vs_offered.png")


def chart_raw_cpu(df, outdir):
    a2 = df[(df.phase == "A2") & (df.group == "raw_saturation")]
    fig, axes = plt.subplots(3, 2, figsize=(12, 10), sharex="row")
    for row, payload in enumerate(PAYLOADS):
        sub = a2[a2.payload == payload]
        for model in ("sync", "async"):
            m = sub[sub.model == model].sort_values("offered_rate")
            if m.empty:
                continue
            axes[row, 0].plot(m.offered_rate / 1000, m.server_cpu_pct,
                              marker="o", color=MODEL_COLOR[model],
                              label=model)
            axes[row, 1].plot(m.offered_rate / 1000, m.client_cpu_util,
                              marker="o", color=MODEL_COLOR[model],
                              label=model)
            bad = m[~m.valid_bool]
            axes[row, 0].scatter(bad.offered_rate / 1000, bad.server_cpu_pct,
                                 marker="x", s=42, color="#d62728")
            axes[row, 1].scatter(bad.offered_rate / 1000, bad.client_cpu_util,
                                 marker="x", s=42, color="#d62728")
        axes[row, 0].axhline(400, color="#555555", linestyle="--", linewidth=1)
        axes[row, 1].axhline(0.90, color="#d62728", linestyle="--", linewidth=1)
        axes[row, 0].set_title(f"Raw {PAYLOAD_LABEL[payload]}: server CPU")
        axes[row, 1].set_title(f"Raw {PAYLOAD_LABEL[payload]}: client CPU")
        axes[row, 0].set_ylabel("server CPU (%)")
        axes[row, 1].set_ylabel("client cores / 5")
        axes[row, 0].legend(fontsize=8)
        for ax in axes[row, :]:
            style_axis(ax)
    axes[-1, 0].set_xlabel("offered rate (K QPS)")
    axes[-1, 1].set_xlabel("offered rate (K QPS)")
    save(fig, outdir, "03_raw_cpu_vs_offered.png")


def chart_connscale(df, outdir):
    sub = df[(df.offered_rate == 200000) & (df.payload == 16384)].copy()
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    qps = sub.groupby("conns")["goodput_qps"].median().sort_index()
    axes[0].plot(qps.index, qps.values / 1000, marker="o", color="#1f77b4")
    axes[0].axhline(200, color="#777777", linestyle="--", linewidth=1,
                    label="offered 200K")
    axes[0].set_xscale("log")
    axes[0].set_ylim(195, 201)
    axes[0].set_yticks([195, 197, 199, 201])
    axes[0].set_xticks(sorted(sub.conns.unique()))
    axes[0].set_xticklabels(sorted(sub.conns.unique()))
    axes[0].set_xlabel("connections")
    axes[0].set_ylabel("goodput (K QPS)")
    axes[0].set_title("16 KiB raw-open @200K: throughput")
    axes[0].legend(fontsize=8)
    style_axis(axes[0])

    for rep, part in sub.groupby("rep"):
        axes[1].scatter(part.conns, part.lat_planned_p99_us / 1000,
                        s=28, alpha=0.7, label=f"rep {rep}")
    p99 = sub.groupby("conns")["lat_planned_p99_us"].median().sort_index()
    axes[1].plot(p99.index, p99.values / 1000, color="#1f77b4",
                 marker="o", linewidth=1.2, label="median")
    axes[1].set_xscale("log")
    axes[1].set_yscale("log")
    axes[1].set_xticks(sorted(sub.conns.unique()))
    axes[1].set_xticklabels(sorted(sub.conns.unique()))
    axes[1].set_xlabel("connections")
    axes[1].set_ylabel("planned P99 RTT (ms)")
    axes[1].set_title("16 KiB raw-open @200K: planned P99")
    axes[1].legend(fontsize=7)
    style_axis(axes[1])
    save(fig, outdir, "04_connscale_200k.png")
def chart_boundary(df, outdir):
    proof = df[df.group == "proof"].copy()
    proof["case"] = (proof["name"].str.replace("sb_proof_", "", regex=False)
                     .str.rsplit("_rep", n=1).str[0])
    label = {
        "pingpong_64k_c100": "raw 64K c100",
        "pingpong_64k_c500": "raw 64K c500",
        "frame-single_64k_c100": "frame 64K c100",
        "frame-single_64k_c500": "frame 64K c500",
        "pingpong_16k_c500": "raw 16K c500",
        "frame-single_16k_c500": "frame 16K c500",
    }
    order = list(label)
    cols = ["server_sub_p2_cpu_pct", "server_sub_p4_cpu_pct",
            "server_sub_p6_cpu_pct", "server_sub_p8_cpu_pct"]
    fig, ax = plt.subplots(figsize=(12, 4.5))
    x = np.arange(len(order))
    width = 0.18
    for i, col in enumerate(cols):
        vals = proof.groupby("case")[col].median().reindex(order)
        ax.bar(x + (i - 1.5) * width, vals.values, width,
               label=col.replace("server_sub_", "").replace("_cpu_pct", ""))
    main_vals = proof.groupby("case")["server_main_cpu_pct"].median().reindex(order)
    ax.bar(x, main_vals.values, width=0.18, color="#555555", label="main")
    ax.axhline(90, color="#d62728", linestyle="--", linewidth=1,
               label="90% saturation")
    ax.set_xticks(x, [label[name] for name in order], rotation=15)
    ax.set_ylim(0, 110)
    ax.set_ylabel("median CPU (%)")
    ax.set_title("Server boundary proof: 4 SubReactors saturated, main idle")
    ax.legend(fontsize=7, ncol=5)
    style_axis(ax)
    save(fig, outdir, "05_server_boundary.png")


def chart_flamegraph(outdir):
    metrics = ["on_read", "on_send", "__memmove self",
               "_copy_to_iter self", "epoll_ctl"]
    data = {
        "11 B sync": [28.72, 56.21, 0.16, 2.28, 10.93],
        "16 KiB sync": [72.97, 21.81, 11.99, 7.98, 5.23],
        "64 KiB sync": [79.01, 18.60, 25.53, 7.95, 1.60],
    }
    fig, ax = plt.subplots(figsize=(11, 4.5))
    x = np.arange(len(metrics))
    width = 0.25
    for i, (case, values) in enumerate(data.items()):
        ax.bar(x + (i - 1) * width, values, width, label=case)
    ax.set_xticks(x, metrics)
    ax.set_ylabel("share of server period (%)")
    ax.set_title("Server hotspots by payload (inclusive; memmove/copy are self)")
    ax.legend(fontsize=8)
    style_axis(ax)
    save(fig, outdir, "06_flamegraph_hotspots.png")


def chart_memmove(outdir):
    categories = ["on_read total", "of which resize/append",
                  "send_operation", "publish_stream"]
    data = {
        "16 KiB sync": [4.48, 2.25, 2.81, 4.69],
        "64 KiB sync": [9.40, 4.12, 8.21, 7.92],
    }
    fig, ax = plt.subplots(figsize=(10, 4.2))
    x = np.arange(len(categories))
    width = 0.34
    for i, (case, values) in enumerate(data.items()):
        ax.bar(x + (i - 0.5) * width, values, width, label=case)
    ax.set_xticks(x, categories, rotation=10)
    ax.set_ylabel("__memmove self share of server period (%)")
    ax.set_title("Where the user-space memmove sits (server)")
    ax.text(0.01, 0.96, "11 B sync total __memmove = 0.16%",
            transform=ax.transAxes, fontsize=8, va="top")
    ax.legend(fontsize=8)
    style_axis(ax)
    save(fig, outdir, "07_memmove_attribution.png")
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default=str(DEFAULT_OUT))
    args = parser.parse_args()
    outdir = Path(args.out)
    throughput = load_csv(CAMPAIGN / "throughput_latency/results.csv")
    connscale = load_csv(CAMPAIGN / "connscale/results.csv")
    boundary = load_csv(BOUNDARY / "cpu_results.csv")

    chart_validity(throughput, outdir)
    chart_raw_saturation(throughput, outdir)
    chart_raw_cpu(throughput, outdir)
    chart_connscale(connscale, outdir)
    chart_boundary(boundary, outdir)
    chart_flamegraph(outdir)
    chart_memmove(outdir)

    # Save the exact chart inputs for auditability.
    a2 = throughput[(throughput.phase == "A2")
                    & (throughput.group == "raw_saturation")]
    a2.to_csv(outdir / "chart_a2_raw.csv", index=False)
    connscale[(connscale.offered_rate == 200000)
              & (connscale.payload == 16384)].to_csv(
                  outdir / "chart_connscale_200k.csv", index=False)
    proof = boundary[boundary.group == "proof"]
    proof.to_csv(outdir / "chart_server_boundary_proof.csv", index=False)

    # Values are the folded/perf-derived numbers documented in docs/16.
    flame_metrics = pd.DataFrame({
        "case": ["11 B sync", "16 KiB sync", "64 KiB sync"],
        "on_read": [28.72, 72.97, 79.01],
        "on_send": [56.21, 21.81, 18.60],
        "__memmove_self": [0.16, 11.99, 25.53],
        "_copy_to_iter_self": [2.28, 7.98, 7.95],
        "epoll_ctl": [10.93, 5.23, 1.60],
    })
    flame_metrics.to_csv(outdir / "chart_flamegraph_metrics.csv", index=False)
    memmove = pd.DataFrame({
        "case": ["16 KiB sync", "64 KiB sync"],
        "on_read_total": [4.48, 9.40],
        "resize_append": [2.25, 4.12],
        "send_operation": [2.81, 8.21],
        "publish_stream": [4.69, 7.92],
    })
    memmove.to_csv(outdir / "chart_memmove_attribution.csv", index=False)

    summary = {
        "sources": {
            "throughput_latency": str(CAMPAIGN / "throughput_latency/results.csv"),
            "connscale": str(CAMPAIGN / "connscale/results.csv"),
            "server_boundary": str(BOUNDARY / "cpu_results.csv"),
            "flamegraph": str(ROOT / "rebenchmark/docs/16_flamegraph_baseline.md"),
        },
        "throughput_latency": {
            "rows": int(len(throughput)),
            "valid": int(throughput.valid_bool.sum()),
            "invalid": int((~throughput.valid_bool).sum()),
        },
        "connscale": {
            "rows": int(len(connscale)),
            "valid": int(connscale.valid_bool.sum()),
            "invalid": int((~connscale.valid_bool).sum()),
        },
        "server_boundary": {
            "rows": int(len(boundary)),
            "proof_rows": int(len(proof)),
        },
        "charts": sorted(p.name for p in outdir.glob("*.png")),
    }
    (outdir / "chart_summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False) + "\n")
    print(json.dumps(summary, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
