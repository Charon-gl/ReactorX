#!/usr/bin/env python3
"""Connection-scaling experiment for the sync 16 KiB raw echo path.

The total offered rate is held constant while the connection count changes.
This isolates connection-management cost from throughput/latency saturation.
"""

import argparse
import csv
import json
import statistics
import sys
from pathlib import Path

import bench_common as bc

PAYLOAD = 16384
MODEL = "sync"
PROTOCOL = "raw"
MODE = "raw-open"
DEFAULT_RATES = (50000, 100000, 150000, 200000)
DEFAULT_CONNS = (50, 100, 500, 1000, 2000)
DEFAULT_DEPTH = 32

RESULT_FIELDS = [
    "phase", "group", "name", "model", "protocol", "mode",
    "payload", "conns", "workers", "depth", "offered_rate", "rep",
    "actual_send_rate", "goodput_qps", "qps_ratio",
    "lat_planned_p50_us", "lat_planned_p95_us", "lat_planned_p99_us",
    "lat_planned_p999_us", "lat_actual_p99_us",
    "client_lag_max_us", "send_queue_max", "backpressure",
    "backpressure_ratio", "errors", "timeouts",
    "client_cpu_cores", "client_cpu_util", "max_worker_cpu",
    "cpu_saturated", "client_limited",
    "server_cpu_pct", "server_cpu_pct_max",
    "server_rss_mb", "server_rss_mb_end", "server_rss_mb_delta",
    "server_fds", "server_fds_end",
    "server_conns_established",
    "server_tcp_tx_queue_max_kb", "server_tcp_rx_queue_max_kb",
    "worker_queue_max", "stats_rows",
    "returncode", "valid", "notes",
]


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="", help="base output directory")
    p.add_argument("--out", default="", help="exact connscale output directory")
    p.add_argument("--port", type=int, default=17800)
    p.add_argument("--warmup", type=int, default=10)
    p.add_argument("--duration", type=int, default=30)
    p.add_argument("--workers", type=int, default=5)
    p.add_argument("--client-cpus", default=bc.CLIENT_CPUS,
                   help="client CPU set; default 12,16,17,18,19 (5E)")
    p.add_argument("--main-cpu", type=int, default=bc.CLIENT_MAIN_CPU)
    p.add_argument("--rates", default=",".join(str(v) for v in DEFAULT_RATES),
                   help="comma-separated total offered chunks/s")
    p.add_argument("--conns", default=",".join(str(v) for v in DEFAULT_CONNS),
                   help="comma-separated connection counts")
    p.add_argument("--depth", type=int, default=DEFAULT_DEPTH,
                   help="per-connection in-flight window")
    p.add_argument("--reps", type=int, default=3)
    p.add_argument("--rss-limit-mb", type=int, default=4096)
    p.add_argument("--tx-queue-limit-kb", type=int, default=65536,
                   help="mark result invalid if kernel TCP tx queue exceeds this")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--resume", action="store_true",
                   help="skip cases that already have run.json")
    p.add_argument("--no-analyze", action="store_true")
    return p.parse_args()


def parse_int_list(text, name):
    values = []
    for item in text.split(","):
        item = item.strip()
        if not item:
            continue
        try:
            value = int(item)
        except ValueError:
            raise SystemExit(f"invalid {name} value: {item}")
        if value <= 0:
            raise SystemExit(f"{name} must be positive: {item}")
        values.append(value)
    if not values:
        raise SystemExit(f"{name} must not be empty")
    return tuple(values)


def build_cases(rate_values, conn_values, depth, reps, workers):
    cases = []
    for rep in range(1, reps + 1):
        for rate in rate_values:
            for conns in conn_values:
                rate_tag = int(rate // 1000)
                name = (
                    f"cs_sync_raw_16k_c{conns}_d{depth}"
                    f"_r{rate_tag}k_rep{rep}"
                )
                cases.append({
                    "phase": "CS",
                    "group": "connscale",
                    "name": name,
                    "model": MODEL,
                    "protocol": PROTOCOL,
                    "mode": MODE,
                    "payload": PAYLOAD,
                    "conns": conns,
                    "workers": workers,
                    "depth": depth,
                    "rate": rate,
                    "rep": rep,
                })
    return cases


def make_server_args(case, port, case_dir):
    return [
        "--port", str(port), "--sub", "4",
        "--model", MODEL, "--workers", "4",
        "--main-cpu", bc.SERVER_MAIN_CPU,
        "--sub-cpus", bc.SERVER_SUB_CPUS,
        "--protocol", PROTOCOL,
        "--stats-file", str(case_dir / "server_stats.jsonl"),
    ]


def make_client_args(case, port, case_dir, args):
    return [
        "--host", "127.0.0.1", "--port", str(port),
        "--mode", MODE, "--conns", str(case["conns"]),
        "--workers", str(case["workers"]), "--payload", str(PAYLOAD),
        "--depth", str(case["depth"]), "--rate", str(case["rate"]),
        "--warmup", str(args.warmup), "--duration", str(args.duration),
        "--timeout", "5",
        "--client-cpus", args.client_cpus,
        "--main-cpu", str(args.main_cpu),
        "--out", str(case_dir / "client"),
    ]


def number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def truth(value):
    return value is True or str(value).lower() in ("1", "true", "yes")


def load_stats(case_dir):
    path = Path(case_dir) / "server_stats.jsonl"
    rows = []
    if not path.is_file():
        return rows
    try:
        for line in path.read_text().splitlines():
            if line.strip():
                rows.append(json.loads(line))
    except (OSError, json.JSONDecodeError):
        return []
    return rows


def measurement_rows(rows, result, duration):
    start = result.get("measure_start_ns")
    end = result.get("measure_end_ns")
    if isinstance(start, (int, float)) and isinstance(end, (int, float)):
        selected = [
            row for row in rows
            if isinstance(row.get("ts_ns"), (int, float))
            and start <= row["ts_ns"] <= end
        ]
        if selected:
            return selected
    return rows[-max(1, duration):]


def max_field(rows, key):
    values = [number(row.get(key)) for row in rows]
    values = [value for value in values if value is not None]
    return max(values) if values else 0.0


def mean_field(rows, key):
    values = [number(row.get(key)) for row in rows]
    values = [value for value in values if value is not None]
    return statistics.fmean(values) if values else 0.0


def last_field(rows, key, default=0):
    for row in reversed(rows):
        value = row.get(key)
        if value is not None and value != "":
            return value
    return default


def aggregate_stats(case_dir, result, duration):
    rows = load_stats(case_dir)
    window = measurement_rows(rows, result, duration)
    if not window:
        return {
            "server_cpu_pct": "", "server_cpu_pct_max": "",
            "server_rss_mb": "", "server_rss_mb_end": "",
            "server_rss_mb_delta": "", "server_fds": "",
            "server_fds_end": "", "server_conns_established": "",
            "server_tcp_tx_queue_max_kb": "",
            "server_tcp_rx_queue_max_kb": "",
            "worker_queue_max": "", "stats_rows": 0,
        }

    rss_values = [number(row.get("rss_mb")) for row in window]
    rss_values = [v for v in rss_values if v is not None]
    rss_start = rss_values[0] if rss_values else 0.0
    rss_end = rss_values[-1] if rss_values else 0.0

    queue_values = []
    for row in window:
        for value in row.get("worker_queue_max", []) or []:
            value = number(value)
            if value is not None and value < 10**9:
                queue_values.append(value)

    return {
        "server_cpu_pct": mean_field(window, "process_cpu_pct"),
        "server_cpu_pct_max": max_field(window, "process_cpu_pct"),
        "server_rss_mb": max(rss_values) if rss_values else 0.0,
        "server_rss_mb_end": rss_end,
        "server_rss_mb_delta": rss_end - rss_start,
        "server_fds": max_field(window, "fds"),
        "server_fds_end": last_field(window, "fds"),
        "server_conns_established": last_field(
            window, "server_conns_established"),
        "server_tcp_tx_queue_max_kb": max_field(
            window, "server_tcp_tx_queue_kb"),
        "server_tcp_rx_queue_max_kb": max_field(
            window, "server_tcp_rx_queue_kb"),
        "worker_queue_max": max(queue_values) if queue_values else 0,
        "stats_rows": len(window),
    }


def make_row(case, item, stats, args):
    result = item.get("result", {}) or {}
    row = {
        "phase": case["phase"],
        "group": case["group"],
        "name": case["name"],
        "model": case["model"],
        "protocol": case["protocol"],
        "mode": case["mode"],
        "payload": case["payload"],
        "conns": case["conns"],
        "workers": case["workers"],
        "depth": case["depth"],
        "offered_rate": case["rate"],
        "rep": case["rep"],
    }
    for key in (
        "actual_send_rate", "goodput_qps", "qps_ratio",
        "lat_planned_p50_us", "lat_planned_p95_us", "lat_planned_p99_us",
        "lat_planned_p999_us", "lat_actual_p99_us",
        "client_lag_max_us", "send_queue_max", "backpressure",
        "backpressure_ratio", "errors", "timeouts",
        "client_cpu_cores", "client_cpu_util", "max_worker_cpu",
        "cpu_saturated", "client_limited",
    ):
        row[key] = result.get(key, "")

    row.update(stats)
    row["returncode"] = item.get("returncode", 1)

    notes = []
    if row["returncode"] != 0:
        notes.append("client_returncode")
    if result.get("errors", 0):
        notes.append("errors")
    if result.get("timeouts", 0):
        notes.append("timeouts")

    qps_ratio = number(result.get("qps_ratio")) or 0.0
    if case["rate"] > 0 and qps_ratio < 0.98:
        notes.append("qps_ratio<0.98")
    if truth(result.get("client_limited")):
        notes.append("client_limited")

    rss = number(stats.get("server_rss_mb")) or 0.0
    if rss > args.rss_limit_mb:
        notes.append("server_rss_high")
    tx_queue = number(stats.get("server_tcp_tx_queue_max_kb")) or 0.0
    if tx_queue > args.tx_queue_limit_kb:
        notes.append("server_tx_queue_high")

    established = number(stats.get("server_conns_established"))
    if established is None:
        notes.append("conns_metric_missing")
    elif abs(established - case["conns"]) > max(1.0, case["conns"] * 0.01):
        notes.append("conns_short")

    row["valid"] = not notes
    row["notes"] = ",".join(notes)
    return row


def write_table(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=RESULT_FIELDS,
                                extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def write_summary(rows, outdir):
    valid = sum(1 for row in rows if truth(row.get("valid")))
    summary = {
        "total": len(rows),
        "valid": valid,
        "invalid": len(rows) - valid,
        "by_phase": {},
    }
    for row in rows:
        phase = row.get("phase", "")
        bucket = summary["by_phase"].setdefault(
            phase, {"total": 0, "valid": 0})
        bucket["total"] += 1
        if truth(row.get("valid")):
            bucket["valid"] += 1
    (Path(outdir) / "summary.json").write_text(json.dumps(summary, indent=2))
    return summary


def write_analysis(outdir):
    try:
        import analyze_connscale
        analyze_connscale.write_reports(outdir)
        bc.log("analysis: summary.md / summary_median.json")
    except Exception as exc:
        bc.log(f"analysis skipped: {exc}")


def main():
    args = parse_args()
    rates = parse_int_list(args.rates, "rates")
    conns = parse_int_list(args.conns, "conns")
    if args.reps <= 0:
        raise SystemExit("--reps must be > 0")
    if args.depth <= 0:
        raise SystemExit("--depth must be > 0")

    bc.raise_nofile()
    if args.out:
        outdir = Path(args.out)
        outdir.mkdir(parents=True, exist_ok=True)
    else:
        outdir = bc.timestamp_dir("connscale", args.base or None)

    cases = build_cases(rates, conns, args.depth, args.reps, args.workers)
    plan = {"args": vars(args), "rates": rates, "conns": conns,
            "cases": cases}
    (outdir / "plan.json").write_text(json.dumps(plan, indent=2))
    bc.log(f"planned {len(cases)} cases -> {outdir}")

    if args.dry_run:
        for case in cases[:8]:
            bc.log(f"dry-run case: {case['name']}")
        bc.log("dry-run complete")
        return 0

    rows = []
    port = args.port
    try:
        with bc.CpuLock(outdir):
            for index, case in enumerate(cases, 1):
                case_dir = outdir / case["name"]
                case_dir.mkdir(parents=True, exist_ok=True)
                bc.log(f"[{index}/{len(cases)}] {case['name']}")

                if args.resume and (case_dir / "run.json").is_file():
                    try:
                        saved = json.loads(
                            (case_dir / "run.json").read_text())
                        item = {
                            "name": case["name"],
                            "returncode": saved.get("client_returncode", 1),
                            "result": saved.get("result", {}),
                        }
                        rows.append(make_row(
                            case, item,
                            aggregate_stats(case_dir, item["result"],
                                            args.duration), args))
                        write_table(outdir / "results.csv", rows)
                        bc.log("  resumed")
                        port += 1
                        continue
                    except (OSError, json.JSONDecodeError):
                        pass

                server_args = make_server_args(case, port, case_dir)
                client_args = make_client_args(case, port, case_dir, args)
                try:
                    item = bc.run_case(
                        case["name"], outdir, server_args, client_args,
                        client_cpus=args.client_cpus)
                except Exception as exc:
                    bc.log(f"  failed: {exc}")
                    item = {"name": case["name"], "returncode": 1,
                            "result": {}, "error": str(exc)}

                stats = aggregate_stats(case_dir, item.get("result", {}),
                                        args.duration)
                row = make_row(case, item, stats, args)
                rows.append(row)
                write_table(outdir / "results.csv", rows)
                bc.log(
                    f"  valid={row['valid']} goodput={row['goodput_qps']} "
                    f"ratio={row['qps_ratio']} p99={row['lat_planned_p99_us']} "
                    f"cpu={row['server_cpu_pct']} "
                    f"conns={row['server_conns_established']} "
                    f"notes={row['notes']}"
                )
                port += 1
    except Exception as exc:
        bc.log(f"connscale aborted: {exc}")
        write_table(outdir / "results.csv", rows)
        write_summary(rows, outdir)
        if not args.no_analyze:
            write_analysis(outdir)
        return 1

    write_table(outdir / "results.csv", rows)
    summary = write_summary(rows, outdir)
    if not args.no_analyze:
        write_analysis(outdir)
    bc.log(f"output: {outdir}")
    bc.log(f"valid={summary['valid']} invalid={summary['invalid']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())