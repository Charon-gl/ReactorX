#!/usr/bin/env python3
"""Summarize the connection-scaling experiment by rate and connection count."""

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
    "max_worker_cpu", "server_cpu_pct", "server_cpu_pct_max",
    "server_rss_mb", "server_rss_mb_end", "server_rss_mb_delta",
    "server_fds", "server_fds_end", "server_conns_established",
    "server_tcp_tx_queue_max_kb", "server_tcp_rx_queue_max_kb",
    "worker_queue_max", "stats_rows",
]

DELTA_FIELDS = [
    "lat_planned_p99_us", "server_cpu_pct", "server_rss_mb",
    "server_tcp_tx_queue_max_kb",
]

KEY_FIELDS = ["phase", "group", "model", "protocol", "payload",
              "offered_rate", "conns", "depth"]


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-dir", required=True,
                        help="connscale output directory containing results.csv")
    return parser.parse_args()


def number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def truth(value):
    return value is True or str(value).lower() in ("1", "true", "yes")


def median_value(rows, key):
    values = [number(row.get(key)) for row in rows]
    values = [value for value in values if value is not None]
    return statistics.median(values) if values else ""


def load_rows(run_dir):
    path = Path(run_dir) / "results.csv"
    with open(path, newline="") as handle:
        return list(csv.DictReader(handle))


def summarize(rows):
    groups = defaultdict(list)
    for row in rows:
        key = tuple(row.get(field, "") for field in KEY_FIELDS)
        groups[key].append(row)

    result = []
    for key, members in groups.items():
        first = members[0]
        item = {field: first.get(field, "") for field in KEY_FIELDS}
        item["n"] = len(members)
        item["valid_count"] = sum(1 for row in members if truth(row.get("valid")))
        item["valid"] = item["valid_count"] == len(members)
        item["client_limited"] = any(
            truth(row.get("client_limited")) for row in members)
        item["notes"] = ";".join(sorted({
            row.get("notes", "") for row in members
            if row.get("notes")
        }))
        for field in NUMERIC:
            item[field] = median_value(members, field)
        result.append(item)

    result.sort(key=lambda item: (
        number(item.get("offered_rate")) or 0,
        number(item.get("conns")) or 0,
    ))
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
            if field in ("goodput_qps", "server_cpu_pct",
                         "server_cpu_pct_max", "server_rss_mb",
                         "server_tcp_tx_queue_max_kb",
                         "server_tcp_rx_queue_max_kb",
                         "server_fds", "server_conns_established"):
                value = fmt(value)
            elif field in ("qps_ratio", "backpressure_ratio",
                           "client_cpu_util"):
                value = fmt(value, 3)
            elif field == "lat_planned_p99_us":
                value = f"{fmt(value, 0)} us"
            elif field == "valid":
                value = "yes" if item.get("valid") else "no"
            cells.append(str(value))
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def add_deltas(groups):
    by_rate = defaultdict(list)
    for item in groups:
        by_rate[str(item.get("offered_rate", ""))].append(item)

    for members in by_rate.values():
        members.sort(key=lambda item: number(item.get("conns")) or 0)
        baseline = members[0] if members else None
        for item in members:
            if baseline is None or item is baseline:
                for field in DELTA_FIELDS:
                    item[f"delta_{field}"] = ""
                continue
            for field in DELTA_FIELDS:
                left = number(item.get(field))
                right = number(baseline.get(field))
                item[f"delta_{field}"] = (
                    left - right if left is not None and right is not None
                    else ""
                )


def write_reports(run_dir):
    run_dir = Path(run_dir)
    rows = load_rows(run_dir)
    groups = summarize(rows)
    add_deltas(groups)
    (run_dir / "summary_median.json").write_text(
        json.dumps(groups, indent=2))

    by_rate = defaultdict(list)
    for item in groups:
        by_rate[str(item.get("offered_rate", ""))].append(item)

    sections = []
    total_valid = sum(truth(item.get("valid")) for item in groups)
    sections.append("# Connection Scaling Summary\n")
    sections.append(
        f"- cases: {len(rows)}\n"
        f"- groups: {len(groups)}\n"
        f"- valid groups: {total_valid}\n"
        f"- invalid groups: {len(groups) - total_valid}\n"
    )
    sections.append(
        "Queue is the kernel TCP tx/rx queue summed from `/proc/net/tcp`; "
        "sync has no worker queue.\n")

    for rate in sorted(by_rate, key=lambda value: int(value or 0)):
        members = sorted(by_rate[rate],
                         key=lambda item: number(item.get("conns")) or 0)
        sections.append(f"## Offered rate {rate} chunks/s\n")
        sections.append(table_for(members, [
            "conns", "n", "valid", "goodput_qps", "qps_ratio",
            "lat_planned_p99_us", "server_cpu_pct", "server_rss_mb",
            "server_tcp_tx_queue_max_kb", "server_conns_established",
            "client_cpu_util",
        ]))
        sections.append("")
        sections.append("Delta vs lowest connection count at this rate:\n")
        sections.append(table_for(members, [
            "conns", "delta_lat_planned_p99_us", "delta_server_cpu_pct",
            "delta_server_rss_mb", "delta_server_tcp_tx_queue_max_kb",
        ]))
        sections.append("")

    (run_dir / "summary.md").write_text("\n".join(sections))
    return groups


def main():
    args = parse_args()
    groups = write_reports(args.run_dir)
    print(f"groups={len(groups)}")
    print(f"summary: {Path(args.run_dir) / 'summary.md'}")


if __name__ == "__main__":
    main()