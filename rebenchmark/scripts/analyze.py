#!/usr/bin/env python3
"""Aggregate formal results.csv into median summaries and markdown tables."""

import argparse
import csv
import json
import statistics
from collections import defaultdict
from pathlib import Path

NUMERIC = [
    "actual_send_rate", "goodput_qps", "qps_ratio",
    "lat_planned_p50_us", "lat_planned_p95_us", "lat_planned_p99_us",
    "lat_planned_p999_us", "lat_actual_p99_us",
    "client_lag_max_us", "send_queue_max", "backpressure",
    "backpressure_ratio", "client_cpu_cores", "client_cpu_util",
    "server_cpu_pct", "server_rss_mb", "server_fds", "worker_queue_max",
]

KEY_FIELDS = [
    "phase", "group", "model", "protocol", "payload", "conns", "depth",
    "offered_rate",
]

TABLE_FIELDS = [
    "goodput_qps", "qps_ratio", "lat_planned_p99_us",
    "client_cpu_util", "client_limited", "valid",
]


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--run-dir", required=True,
                   help="formal output directory containing results.csv")
    return p.parse_args()


def number(value):
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def truth(value):
    return str(value).lower() in ("1", "true", "yes")


def load_rows(run_dir):
    path = Path(run_dir) / "results.csv"
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    for row in rows:
        def n(key):
            value = number(row.get(key))
            return value if value is not None else 0.0

        rate = n("offered_rate")
        limited = (
            n("client_cpu_util") >= 0.90
            or (rate > 0 and n("qps_ratio") < 0.98)
            or (row.get("mode") != "frame-pipeline"
                and n("backpressure_ratio") > 0.01)
        )
        valid = (
            n("returncode") == 0
            and n("errors") == 0
            and n("timeouts") == 0
            and not limited
            and n("server_rss_mb") <= 4096
            and n("worker_queue_max") <= 100000
        )
        notes = []
        if n("returncode") != 0:
            notes.append("client_returncode")
        if n("errors"):
            notes.append("errors")
        if n("timeouts"):
            notes.append("timeouts")
        if limited:
            notes.append("client_limited")
        if rate > 0 and n("qps_ratio") < 0.98:
            notes.append("qps_ratio<0.98")
        if n("server_rss_mb") > 4096:
            notes.append("server_rss_high")
        if n("worker_queue_max") > 100000:
            notes.append("worker_queue_high")
        row["valid_bool"] = valid
        row["client_limited_bool"] = limited
        row["notes_effective"] = ",".join(notes)
    return rows


def median_value(rows, key):
    values = [number(row.get(key)) for row in rows]
    values = [value for value in values if value is not None]
    return statistics.median(values) if values else ""


def summarize(rows):
    groups = defaultdict(list)
    for row in rows:
        key = tuple(row.get(field, "") for field in KEY_FIELDS)
        groups[key].append(row)

    result = []
    for key, members in sorted(groups.items()):
        first = members[0]
        item = {field: first.get(field, "") for field in KEY_FIELDS}
        item["n"] = len(members)
        item["valid_count"] = sum(1 for row in members if row["valid_bool"])
        item["valid"] = item["valid_count"] == len(members)
        item["client_limited"] = any(
            row["client_limited_bool"] for row in members)
        notes = sorted({row.get("notes_effective", "") for row in members
                        if row.get("notes_effective")})
        item["notes"] = ";".join(notes)
        for field in NUMERIC:
            item[field] = median_value(members, field)
        result.append(item)
    return result


def fmt(value, digits=0):
    if value == "" or value is None:
        return "-"
    try:
        if digits == 0:
            return f"{float(value):.0f}"
        return f"{float(value):.{digits}f}"
    except (TypeError, ValueError):
        return str(value)


def table_for(groups, fields):
    lines = ["| " + " | ".join(fields) + " |",
             "|" + "|".join(["---"] * len(fields)) + "|"]
    for item in groups:
        cells = []
        for field in fields:
            value = item.get(field, "")
            if field in ("goodput_qps", "actual_send_rate"):
                value = fmt(value)
            elif field == "qps_ratio":
                value = fmt(value, 3)
            elif field == "lat_planned_p99_us":
                value = f"{fmt(value, 0)} µs"
            elif field in ("client_cpu_util", "backpressure_ratio"):
                value = fmt(value, 3)
            elif field == "client_limited":
                value = "yes" if item.get("client_limited") else "no"
            elif field == "valid":
                value = "yes" if item.get("valid") else "no"
            cells.append(str(value))
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def write_reports(run_dir):
    run_dir = Path(run_dir)
    rows = load_rows(run_dir)
    groups = summarize(rows)
    (run_dir / "summary_median.json").write_text(
        json.dumps(groups, indent=2))

    valid = sum(1 for row in rows if row["valid_bool"])
    by_phase = defaultdict(lambda: {"total": 0, "valid": 0})
    for row in rows:
        bucket = by_phase[row.get("phase", "")]
        bucket["total"] += 1
        if row["valid_bool"]:
            bucket["valid"] += 1
    (run_dir / "summary.json").write_text(json.dumps({
        "total": len(rows),
        "valid": valid,
        "invalid": len(rows) - valid,
        "by_phase": dict(by_phase),
        "validity": "effective: frame-pipeline backpressure excluded",
    }, indent=2))

    sections = []
    for phase in ("A1", "A2", "A3", "B1", "B2"):
        members = [item for item in groups if item["phase"] == phase]
        if not members:
            continue
        sections.append(f"## {phase}\n")
        if phase in ("A1", "B1"):
            fields = ["model", "payload", "conns", "goodput_qps",
                      "lat_planned_p99_us", "client_cpu_util", "valid"]
        elif phase in ("A2", "A3"):
            fields = ["model", "payload", "offered_rate", "goodput_qps",
                      "qps_ratio", "lat_planned_p99_us",
                      "client_cpu_util", "valid"]
        else:
            fields = ["model", "payload", "depth", "offered_rate",
                      "goodput_qps", "lat_planned_p99_us",
                      "client_cpu_util", "valid"]
        sections.append(table_for(members, fields))
        sections.append("")

    valid = sum(1 for row in rows if row["valid_bool"])
    sections.insert(0, "# Formal Benchmark Summary\n\n"
                    f"- total cases: {len(rows)}\n"
                    f"- valid: {valid}\n"
                    f"- invalid: {len(rows) - valid}\n")
    (run_dir / "summary.md").write_text("\n".join(sections))
    return groups


def main():
    args = parse_args()
    groups = write_reports(args.run_dir)
    print(f"groups={len(groups)}")
    print(f"summary: {Path(args.run_dir) / 'summary.md'}")


if __name__ == "__main__":
    main()