#!/usr/bin/env python3
"""Analyze per-CPU / per-thread samples from run_server_boundary.py."""

import argparse
import csv
import json
import statistics
from pathlib import Path

SUB_ROLES = ("sub_p2", "sub_p4", "sub_p6", "sub_p8")
CPU_COLUMNS = (0, 2, 4, 6, 8, 10)
FIELDS = [
    "phase", "group", "name", "rep", "payload", "conns", "depth",
    "offered_rate", "goodput_qps", "qps_ratio", "lat_planned_p99_us",
    "client_cpu_util", "client_limited", "valid", "notes",
    "server_cpu_pct", "server_main_cpu_pct",
    "server_sub_p2_cpu_pct", "server_sub_p4_cpu_pct",
    "server_sub_p6_cpu_pct", "server_sub_p8_cpu_pct",
    "server_sub_avg_cpu_pct", "server_sub_min_cpu_pct",
    "server_sub_max_cpu_pct", "server_sub_saturated_count",
    "server_sub_all_saturated", "server_cpu_imbalance",
    "cpu0_pct", "cpu2_pct", "cpu4_pct", "cpu6_pct", "cpu8_pct",
    "cpu10_pct", "cpu_samples",
]


def numeric(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def load_rows(path):
    with open(path, newline="") as handle:
        return list(csv.DictReader(handle))


def load_samples(path):
    samples = []
    path = Path(path)
    if not path.is_file():
        return samples
    for line in path.read_text().splitlines():
        if not line.strip():
            continue
        try:
            samples.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return samples


def measurement_window(case_dir):
    path = Path(case_dir) / "run.json"
    if not path.is_file():
        return None, None
    try:
        result = json.loads(path.read_text()).get("result", {}) or {}
    except (OSError, json.JSONDecodeError):
        return None, None
    start = result.get("measure_start_ns")
    end = result.get("measure_end_ns")
    if isinstance(start, (int, float)) and isinstance(end, (int, float)):
        return start, end
    return None, None


def select_samples(samples, start, end):
    if start is None or end is None:
        return samples
    chosen = [sample for sample in samples
              if isinstance(sample.get("ts_ns"), (int, float))
              and start <= sample["ts_ns"] <= end]
    return chosen or samples


def thread_values(samples, role):
    values = []
    for sample in samples:
        server = sample.get("server") or {}
        for thread in server.get("threads", []):
            if thread.get("role") == role:
                value = numeric(thread.get("cpu_pct"))
                if value is not None:
                    values.append(value)
    return values


def cpu_values(samples, cpu):
    values = []
    key = str(cpu)
    for sample in samples:
        value = numeric((sample.get("cpus") or {}).get(key, {}).get("busy_pct"))
        if value is not None:
            values.append(value)
    return values


def mean(values):
    return statistics.fmean(values) if values else ""


def build_cpu_row(row, case_dir):
    samples = load_samples(row.get("cpu_samples", ""))
    start, end = measurement_window(case_dir)
    samples = select_samples(samples, start, end)

    result = {key: row.get(key, "") for key in FIELDS
              if key in ("phase", "group", "name", "rep", "payload",
                         "conns", "depth", "offered_rate", "goodput_qps",
                         "qps_ratio", "lat_planned_p99_us", "client_cpu_util",
                         "client_limited", "valid", "notes",
                         "server_cpu_pct")}
    sub_means = {}
    for role in SUB_ROLES:
        value = mean(thread_values(samples, role))
        sub_means[role] = value
        result[f"server_{role}_cpu_pct"] = value

    main = mean(thread_values(samples, "main"))
    result["server_main_cpu_pct"] = main
    numeric_subs = [value for value in sub_means.values()
                    if isinstance(value, (int, float))]
    result["server_sub_avg_cpu_pct"] = (
        statistics.fmean(numeric_subs) if numeric_subs else "")
    result["server_sub_min_cpu_pct"] = min(numeric_subs) if numeric_subs else ""
    result["server_sub_max_cpu_pct"] = max(numeric_subs) if numeric_subs else ""
    result["server_sub_saturated_count"] = sum(
        1 for value in numeric_subs if value >= 90.0)
    result["server_sub_all_saturated"] = (
        len(numeric_subs) == len(SUB_ROLES)
        and all(value >= 90.0 for value in numeric_subs))
    result["server_cpu_imbalance"] = (
        max(numeric_subs) - min(numeric_subs) if numeric_subs else "")

    for cpu in CPU_COLUMNS:
        result[f"cpu{cpu}_pct"] = mean(cpu_values(samples, cpu))
    result["cpu_samples"] = len(samples)
    return result


def fmt(value, digits=1):
    if isinstance(value, (int, float)):
        return f"{value:.{digits}f}"
    return str(value)


def proof_ok(row):
    main = numeric(row.get("server_main_cpu_pct"))
    client = numeric(row.get("client_cpu_util"))
    return (
        row.get("group") == "proof"
        and str(row.get("valid")).lower() == "true"
        and str(row.get("server_sub_all_saturated")).lower() == "true"
        and main is not None and main <= 5.0
        and client is not None and client < 0.85
    )


def write_reports(run_dir):
    run_dir = Path(run_dir)
    rows = load_rows(run_dir / "results.csv")
    cpu_rows = []
    for row in rows:
        case_dir = run_dir / row["name"]
        cpu_row = build_cpu_row(row, case_dir)
        # Prefer the process total from the sample window when the runner's
        # server_stats field is absent.
        if not cpu_row.get("server_cpu_pct"):
            samples = load_samples(row.get("cpu_samples", ""))
            start, end = measurement_window(case_dir)
            samples = select_samples(samples, start, end)
            process = [
                numeric((sample.get("server") or {}).get("process_cpu_pct"))
                for sample in samples
            ]
            process = [value for value in process if value is not None]
            cpu_row["server_cpu_pct"] = mean(process)
        cpu_rows.append(cpu_row)

    with open(run_dir / "cpu_results.csv", "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS,
                                extrasaction="ignore")
        writer.writeheader()
        writer.writerows(cpu_rows)

    proof = [row for row in cpu_rows if row["group"] == "proof"]
    passes = sum(1 for row in proof if proof_ok(row))
    lines = [
        "# Server Boundary CPU Summary",
        "",
        f"- cases: {len(cpu_rows)}",
        f"- proof cases: {len(proof)}",
        f"- proof pass: {passes}",
        "",
        "Proof pass requires: all four SubReactors >= 90%, main <= 5%, "
        "client CPU < 0.85, and valid result.",
        "",
        "## Proof",
        "",
        "| case | rep | server | main | sub2 | sub4 | sub6 | sub8 | sat | client | goodput | P99 us | valid | pass |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|",
    ]
    for row in proof:
        lines.append(
            f"| {row['name']} | {row['rep']} | "
            f"{fmt(row['server_cpu_pct'])} | "
            f"{fmt(row['server_main_cpu_pct'])} | "
            f"{fmt(row['server_sub_p2_cpu_pct'])} | "
            f"{fmt(row['server_sub_p4_cpu_pct'])} | "
            f"{fmt(row['server_sub_p6_cpu_pct'])} | "
            f"{fmt(row['server_sub_p8_cpu_pct'])} | "
            f"{row['server_sub_saturated_count']}/4 | "
            f"{fmt(row['client_cpu_util'], 3)} | "
            f"{fmt(row['goodput_qps'], 0)} | "
            f"{fmt(row['lat_planned_p99_us'], 0)} | "
            f"{row['valid']} | {'yes' if proof_ok(row) else 'no'} |"
        )

    lines += [
        "",
        "## Control",
        "",
        "| case | rep | server | main | sub2 | sub4 | sub6 | sub8 | sat | client | goodput | P99 us | valid |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for row in cpu_rows:
        if row["group"] != "control":
            continue
        lines.append(
            f"| {row['name']} | {row['rep']} | "
            f"{fmt(row['server_cpu_pct'])} | "
            f"{fmt(row['server_main_cpu_pct'])} | "
            f"{fmt(row['server_sub_p2_cpu_pct'])} | "
            f"{fmt(row['server_sub_p4_cpu_pct'])} | "
            f"{fmt(row['server_sub_p6_cpu_pct'])} | "
            f"{fmt(row['server_sub_p8_cpu_pct'])} | "
            f"{row['server_sub_saturated_count']}/4 | "
            f"{fmt(row['client_cpu_util'], 3)} | "
            f"{fmt(row['goodput_qps'], 0)} | "
            f"{fmt(row['lat_planned_p99_us'], 0)} | "
            f"{row['valid']} |"
        )

    (run_dir / "cpu_summary.md").write_text("\n".join(lines) + "\n")
    (run_dir / "cpu_summary.json").write_text(json.dumps({
        "cases": len(cpu_rows),
        "proof_cases": len(proof),
        "proof_pass": passes,
    }, indent=2))
    print(f"wrote {run_dir / 'cpu_results.csv'}")
    print(f"wrote {run_dir / 'cpu_summary.md'}")
    return {"cases": len(cpu_rows), "proof_pass": passes}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-dir", required=True)
    args = parser.parse_args()
    write_reports(args.run_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())