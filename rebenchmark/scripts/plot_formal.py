#!/usr/bin/env python3
"""Generate charts and chart data from a formal benchmark run."""

import argparse
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

import analyze

NUMERIC = [
    "actual_send_rate", "goodput_qps", "qps_ratio",
    "lat_planned_p50_us", "lat_planned_p95_us", "lat_planned_p99_us",
    "lat_planned_p999_us", "lat_actual_p99_us",
    "client_lag_max_us", "send_queue_max", "backpressure",
    "backpressure_ratio", "client_cpu_cores", "client_cpu_util",
    "server_cpu_pct", "server_rss_mb", "server_fds", "worker_queue_max",
]

PAYLOAD_LABEL = {11: "11 B", 16384: "16 KiB", 65536: "64 KiB"}
MODEL_COLOR = {"sync": "#1f77b4", "async": "#ff7f0e"}
PAYLOAD_COLORS = {11: "#2ca02c", 16384: "#9467bd", 65536: "#d62728"}


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--run-dir", required=True)
    p.add_argument("--out", default="")
    return p.parse_args()


def load_frame(run_dir):
    rows = analyze.load_rows(run_dir)
    df = pd.DataFrame(rows)
    for col in NUMERIC + ["payload", "conns", "depth", "offered_rate"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    df["valid_bool"] = df["valid_bool"].astype(bool)
    df["client_limited_bool"] = df["client_limited_bool"].astype(bool)
    df["payload_label"] = df["payload"].map(PAYLOAD_LABEL)
    return df


def group_median(df, keys):
    grouped = df.groupby(keys, dropna=False)
    return grouped.agg(
        goodput_qps=("goodput_qps", "median"),
        qps_ratio=("qps_ratio", "median"),
        lat_planned_p99_us=("lat_planned_p99_us", "median"),
        client_cpu_util=("client_cpu_util", "median"),
        server_cpu_pct=("server_cpu_pct", "median"),
        server_rss_mb=("server_rss_mb", "median"),
        backpressure_ratio=("backpressure_ratio", "median"),
        valid_bool=("valid_bool", "all"),
    ).reset_index()


def save(fig, outdir, name):
    outdir.mkdir(parents=True, exist_ok=True)
    path = outdir / name
    fig.tight_layout()
    fig.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(fig)
    print(f"chart: {path}")


def style_axis(ax):
    ax.grid(True, which="major", alpha=0.25)
    ax.grid(True, which="minor", alpha=0.10)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)


def main():
    args = parse_args()
    run_dir = Path(args.run_dir)
    outdir = Path(args.out) if args.out else (
        Path("rebenchmark/analysis") / run_dir.parent.name / "charts")
    df = load_frame(run_dir)
    outdir.mkdir(parents=True, exist_ok=True)
    df.to_csv(outdir / "chart_data.csv", index=False)

    # 01 A1: QPS and P99 vs connections.
    fig, axes = plt.subplots(2, 3, figsize=(13, 7), sharex="col")
    a1 = df[df["phase"] == "A1"]
    for col, payload in enumerate((11, 16384, 65536)):
        sub = a1[a1["payload"] == payload]
        for model in ("sync", "async"):
            m = sub[sub["model"] == model]
            g = group_median(m, ["conns"]).sort_values("conns")
            if g.empty:
                continue
            axes[0, col].plot(g["conns"], g["goodput_qps"], marker="o",
                              color=MODEL_COLOR[model], label=model)
            axes[1, col].plot(g["conns"], g["lat_planned_p99_us"],
                              marker="o", color=MODEL_COLOR[model],
                              label=model)
            for _, row in g[~g["valid_bool"]].iterrows():
                axes[0, col].scatter(row["conns"], row["goodput_qps"],
                                     marker="x", color="#d62728", s=38)
                axes[1, col].scatter(row["conns"], row["lat_planned_p99_us"],
                                     marker="x", color="#d62728", s=38)
        axes[0, col].set_title(f"A1 Ping-Pong {PAYLOAD_LABEL[payload]}")
        axes[0, col].set_ylabel("Goodput QPS")
        axes[1, col].set_ylabel("P99 planned RTT (µs)")
        axes[1, col].set_xlabel("connections")
        axes[1, col].set_xscale("log")
        for ax in axes[:, col]:
            style_axis(ax)
    axes[0, 0].legend(fontsize=8)
    save(fig, outdir, "01_a1_pingpong_qps_p99.png")

    # 02 A2: goodput and P99 vs offered rate.
    fig, axes = plt.subplots(3, 2, figsize=(12, 10), sharex=True)
    a2 = df[df["phase"] == "A2"]
    for row, payload in enumerate((11, 16384, 65536)):
        sub = a2[a2["payload"] == payload]
        for model in ("sync", "async"):
            m = sub[sub["model"] == model]
            g = group_median(m, ["offered_rate"]).sort_values("offered_rate")
            if g.empty:
                continue
            axes[row, 0].plot(g["offered_rate"] / 1000, g["goodput_qps"] / 1000,
                              marker="o", color=MODEL_COLOR[model], label=model)
            axes[row, 1].plot(g["offered_rate"] / 1000,
                              g["lat_planned_p99_us"] / 1000,
                              marker="o", color=MODEL_COLOR[model], label=model)
            for _, rr in g[~g["valid_bool"]].iterrows():
                axes[row, 0].scatter(rr["offered_rate"] / 1000,
                                     rr["goodput_qps"] / 1000,
                                     marker="x", color="#d62728", s=45)
                axes[row, 1].scatter(rr["offered_rate"] / 1000,
                                     rr["lat_planned_p99_us"] / 1000,
                                     marker="x", color="#d62728", s=45)
        axes[row, 0].set_title(f"A2 Raw {PAYLOAD_LABEL[payload]}: Goodput")
        axes[row, 1].set_title(f"A2 Raw {PAYLOAD_LABEL[payload]}: P99")
        axes[row, 0].set_ylabel("Goodput (K QPS)")
        axes[row, 1].set_ylabel("P99 planned RTT (ms)")
        axes[row, 1].set_yscale("log")
        axes[row, 1].axhline(5.0, color="#555555", linestyle="--",
                             linewidth=1, label="5 ms SLO")
        for ax in axes[row, :]:
            style_axis(ax)
        axes[row, 1].legend(fontsize=8)
    axes[-1, 0].set_xlabel("Offered rate (K QPS)")
    axes[-1, 1].set_xlabel("Offered rate (K QPS)")
    save(fig, outdir, "02_a2_goodput_p99_vs_rate.png")

    # 03 A2: client and server CPU vs offered rate.
    fig, axes = plt.subplots(3, 2, figsize=(12, 10), sharex=True)
    for row, payload in enumerate((11, 16384, 65536)):
        sub = a2[a2["payload"] == payload]
        for model in ("sync", "async"):
            m = sub[sub["model"] == model]
            g = group_median(m, ["offered_rate"]).sort_values("offered_rate")
            if g.empty:
                continue
            axes[row, 0].plot(g["offered_rate"] / 1000,
                              g["client_cpu_util"],
                              marker="o", color=MODEL_COLOR[model], label=model)
            axes[row, 1].plot(g["offered_rate"] / 1000,
                              g["server_cpu_pct"] / 100.0,
                              marker="o", color=MODEL_COLOR[model], label=model)
        axes[row, 0].set_title(f"A2 {PAYLOAD_LABEL[payload]}: Client CPU")
        axes[row, 1].set_title(f"A2 {PAYLOAD_LABEL[payload]}: Server CPU")
        axes[row, 0].set_ylabel("client cores / 5")
        axes[row, 1].set_ylabel("server CPU cores")
        for ax in axes[row, :]:
            style_axis(ax)
        axes[row, 0].legend(fontsize=8)
    axes[-1, 0].set_xlabel("Offered rate (K QPS)")
    axes[-1, 1].set_xlabel("Offered rate (K QPS)")
    save(fig, outdir, "03_a2_cpu_vs_rate.png")

    # 04 A3: P99 vs rate with SLO line.
    fig, axes = plt.subplots(1, 3, figsize=(13, 4))
    a3 = df[df["phase"] == "A3"]
    for col, payload in enumerate((11, 16384, 65536)):
        sub = a3[a3["payload"] == payload]
        for model in ("sync", "async"):
            m = sub[sub["model"] == model]
            g = group_median(m, ["offered_rate"]).sort_values("offered_rate")
            if g.empty:
                continue
            axes[col].plot(g["offered_rate"] / 1000,
                           g["lat_planned_p99_us"] / 1000,
                           marker="o", color=MODEL_COLOR[model], label=model)
        axes[col].axhline(5.0, color="#555555", linestyle="--", linewidth=1)
        axes[col].set_title(f"A3 Raw SLO {PAYLOAD_LABEL[payload]}")
        axes[col].set_xlabel("Offered rate (K QPS)")
        axes[col].set_ylabel("P99 planned RTT (ms)")
        axes[col].set_yscale("log")
        style_axis(axes[col])
    axes[0].legend(fontsize=8)
    save(fig, outdir, "04_a3_slo_p99.png")

    # 05 Sync vs Async at representative A2 rates.
    representative = {
        11: (100000, 300000, 500000, 600000),
        16384: (100000, 200000, 250000),
        65536: (30000, 50000, 70000),
    }
    fig, axes = plt.subplots(2, 3, figsize=(13, 7), sharex="col")
    for col, payload in enumerate((11, 16384, 65536)):
        sub = a2[a2["payload"] == payload]
        for model in ("sync", "async"):
            m = sub[(sub["model"] == model)
                    & (sub["offered_rate"].isin(representative[payload]))]
            g = group_median(m, ["offered_rate"]).sort_values("offered_rate")
            axes[0, col].plot(g["offered_rate"] / 1000,
                              g["goodput_qps"] / 1000,
                              marker="o", color=MODEL_COLOR[model], label=model)
            axes[1, col].plot(g["offered_rate"] / 1000,
                              g["server_cpu_pct"] / 100.0,
                              marker="o", color=MODEL_COLOR[model], label=model)
        axes[0, col].set_title(f"Sync vs Async: {PAYLOAD_LABEL[payload]}")
        axes[0, col].set_ylabel("Goodput (K QPS)")
        axes[1, col].set_ylabel("Server CPU cores")
        axes[1, col].set_xlabel("Offered rate (K QPS)")
        for ax in axes[:, col]:
            style_axis(ax)
    axes[0, 0].legend(fontsize=8)
    save(fig, outdir, "05_sync_async_comparison.png")

    # 06 Protocol overhead: A1 raw vs B1 frame-single.
    fig, axes = plt.subplots(2, 3, figsize=(13, 7), sharex="col")
    for col, payload in enumerate((11, 16384, 65536)):
        for model in ("sync", "async"):
            raw = df[(df["phase"] == "A1") & (df["payload"] == payload)
                     & (df["model"] == model) & (df["conns"].isin([100, 500]))]
            frame = df[(df["phase"] == "B1") & (df["payload"] == payload)
                       & (df["model"] == model) & (df["conns"].isin([100, 500]))]
            raw_g = group_median(raw, ["conns"]).sort_values("conns")
            frame_g = group_median(frame, ["conns"]).sort_values("conns")
            if not raw_g.empty:
                axes[0, col].plot(raw_g["conns"], raw_g["goodput_qps"] / 1000,
                                  marker="o", linestyle="--",
                                  color=MODEL_COLOR[model],
                                  label=f"raw {model}")
                axes[1, col].plot(raw_g["conns"],
                                  raw_g["lat_planned_p99_us"] / 1000,
                                  marker="o", linestyle="--",
                                  color=MODEL_COLOR[model],
                                  label=f"raw {model}")
            if not frame_g.empty:
                axes[0, col].plot(frame_g["conns"],
                                  frame_g["goodput_qps"] / 1000,
                                  marker="s", color=MODEL_COLOR[model],
                                  label=f"frame {model}")
                axes[1, col].plot(frame_g["conns"],
                                  frame_g["lat_planned_p99_us"] / 1000,
                                  marker="s", color=MODEL_COLOR[model],
                                  label=f"frame {model}")
        axes[0, col].set_title(f"Raw vs Frame Single-flight {PAYLOAD_LABEL[payload]}")
        axes[0, col].set_ylabel("Goodput (K QPS)")
        axes[1, col].set_ylabel("P99 planned RTT (ms)")
        axes[1, col].set_xlabel("connections")
        axes[1, col].set_xscale("log")
        for ax in axes[:, col]:
            style_axis(ax)
    axes[0, 0].legend(fontsize=7, ncol=2)
    save(fig, outdir, "06_raw_vs_frame_single.png")

    # 07 B2: depth effect at a representative rate per payload.
    fig, axes = plt.subplots(2, 3, figsize=(13, 7), sharex="col")
    depth_rate = {11: 300000, 16384: 150000, 65536: 40000}
    b2 = df[df["phase"] == "B2"]
    for col, payload in enumerate((11, 16384, 65536)):
        sub = b2[(b2["payload"] == payload)
                 & (b2["offered_rate"] == depth_rate[payload])]
        for model in ("sync", "async"):
            m = sub[sub["model"] == model]
            g = group_median(m, ["depth"]).sort_values("depth")
            axes[0, col].plot(g["depth"], g["goodput_qps"] / 1000,
                              marker="o", color=MODEL_COLOR[model], label=model)
            axes[1, col].plot(g["depth"], g["lat_planned_p99_us"] / 1000,
                              marker="o", color=MODEL_COLOR[model], label=model)
            for _, rr in g[~g["valid_bool"]].iterrows():
                axes[0, col].scatter(rr["depth"], rr["goodput_qps"] / 1000,
                                     marker="x", color="#d62728", s=45)
                axes[1, col].scatter(rr["depth"],
                                     rr["lat_planned_p99_us"] / 1000,
                                     marker="x", color="#d62728", s=45)
        axes[0, col].set_title(
            f"B2 Pipeline {PAYLOAD_LABEL[payload]} @ {depth_rate[payload]//1000}K")
        axes[0, col].set_ylabel("Goodput (K QPS)")
        axes[1, col].set_ylabel("P99 planned RTT (ms)")
        axes[1, col].set_xlabel("Pipeline depth")
        axes[1, col].set_yscale("log")
        for ax in axes[:, col]:
            style_axis(ax)
    axes[0, 0].legend(fontsize=8)
    for ax in axes[0, :]:
        ax.ticklabel_format(axis="y", useOffset=False, style="plain")
    save(fig, outdir, "07_b2_pipeline_depth.png")

    # 08 Payload effect at A2 observed maximum valid rate.
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    max_rows = []
    for payload in (11, 16384, 65536):
        sub = a2[(a2["payload"] == payload) & a2["valid_bool"]]
        if sub.empty:
            continue
        max_rate = sub["offered_rate"].max()
        max_rows.append((payload, max_rate, sub[sub["offered_rate"] == max_rate]))
    x = np.arange(len(max_rows))
    width = 0.36
    for i, (payload, max_rate, peak) in enumerate(max_rows):
        sync_vals = peak[peak["model"] == "sync"]["goodput_qps"]
        async_vals = peak[peak["model"] == "async"]["goodput_qps"]
        sync_qps = float(sync_vals.median()) if not sync_vals.empty else np.nan
        async_qps = float(async_vals.median()) if not async_vals.empty else np.nan
        axes[0].bar(x[i] - width / 2, sync_qps / 1000, width,
                    color=MODEL_COLOR["sync"], label="sync" if i == 0 else None)
        axes[0].bar(x[i] + width / 2, async_qps / 1000, width,
                    color=MODEL_COLOR["async"], label="async" if i == 0 else None)
        axes[1].bar(x[i] - width / 2, sync_qps * payload / (1024**2), width,
                    color=MODEL_COLOR["sync"])
        axes[1].bar(x[i] + width / 2, async_qps * payload / (1024**2), width,
                    color=MODEL_COLOR["async"])
    labels = [f"{PAYLOAD_LABEL[p]}\n@{r//1000}K" for p, r, _ in max_rows]
    axes[0].set_xticks(x, labels)
    axes[0].set_ylabel("Goodput (K QPS)")
    axes[0].set_title("A2 maximum valid offered rate")
    axes[1].set_xticks(x, labels)
    axes[1].set_ylabel("Echo bandwidth (MiB/s)")
    axes[1].set_title("A2 payload bandwidth at maximum valid rate")
    for ax in axes:
        style_axis(ax)
    axes[0].legend(fontsize=8)
    save(fig, outdir, "08_payload_effect.png")

    # 09 Validity and limiting resource overview.
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    phases = ("A1", "A2", "A3", "B1", "B2")
    valid = [int(((df["phase"] == p) & df["valid_bool"]).sum()) for p in phases]
    invalid = [int(((df["phase"] == p) & ~df["valid_bool"]).sum()) for p in phases]
    axes[0].bar(phases, valid, label="valid", color="#2ca02c")
    axes[0].bar(phases, invalid, bottom=valid, label="invalid", color="#d62728")
    axes[0].set_title("Case validity by phase")
    axes[0].set_ylabel("cases")
    axes[0].legend(fontsize=8)
    style_axis(axes[0])
    a2_valid = a2[a2["valid_bool"]]
    for payload in (11, 16384, 65536):
        sub = a2_valid[a2_valid["payload"] == payload]
        axes[1].scatter(sub["offered_rate"] / 1000,
                        sub["client_cpu_util"], s=18, alpha=0.65,
                        label=PAYLOAD_LABEL[payload],
                        color=PAYLOAD_COLORS[payload])
    axes[1].axhline(0.90, color="#d62728", linestyle="--", linewidth=1,
                    label="90% client limit")
    axes[1].set_title("A2 valid points: client CPU")
    axes[1].set_xlabel("Offered rate (K QPS)")
    axes[1].set_ylabel("client cores / 5")
    axes[1].legend(fontsize=8)
    style_axis(axes[1])
    save(fig, outdir, "09_validity_and_client_cpu.png")

    summary = {
        "run_dir": str(run_dir),
        "charts": sorted(p.name for p in outdir.glob("*.png")),
        "rows": int(len(df)),
        "valid": int(df["valid_bool"].sum()),
        "invalid": int((~df["valid_bool"]).sum()),
    }
    (outdir / "chart_summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()