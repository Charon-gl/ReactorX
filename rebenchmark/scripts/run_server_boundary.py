#!/usr/bin/env python3
"""Run the server-boundary proof cases with per-CPU / per-thread sampling.

This is intentionally separate from run_phase1 / run_connscale.  It repeats
the same benchmark parameters as the formal matrix (10 s warmup, 30 s
measurement, 5E client, 4-sub sync server), but monitors the server's main
thread and four SubReactors individually.
"""

import argparse
import csv
import json
import subprocess
import sys
import time
from pathlib import Path

import bench_common as bc
from per_cpu_monitor import CpuMonitor

SERVER_CPUS = "0,2,4,6,8"
PHASE = "SB"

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
    "server_cpu_pct", "server_cpu_pct_max", "server_rss_mb",
    "server_fds", "returncode", "valid", "notes", "cpu_samples",
]


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="", help="base output directory")
    parser.add_argument("--out", default="",
                        help="exact server_boundary output directory")
    parser.add_argument("--port", type=int, default=18000)
    parser.add_argument("--warmup", type=int, default=10)
    parser.add_argument("--duration", type=int, default=30)
    parser.add_argument("--workers", type=int, default=5)
    parser.add_argument("--client-cpus", default=bc.CLIENT_CPUS)
    parser.add_argument("--main-cpu", type=int, default=bc.CLIENT_MAIN_CPU)
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--monitor-interval", type=float, default=1.0)
    parser.add_argument("--monitor-cpu", type=int, default=10,
                        help="sampler CPU; P10 is free for sync runs")
    parser.add_argument("--rss-limit-mb", type=int, default=4096)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--resume", action="store_true",
                        help="skip cases that already have run.json")
    parser.add_argument("--no-analyze", action="store_true")
    return parser.parse_args()


def make_case(group, mode, protocol, payload, conns, depth, rate, rep):
    label = {11: "11b", 16384: "16k", 65536: "64k"}[payload]
    rate_tag = f"_r{int(rate // 1000)}k" if rate else ""
    depth_tag = f"_d{depth}" if depth != 1 else ""
    name = f"sb_{group}_{mode}_{label}_c{conns}{depth_tag}{rate_tag}_rep{rep}"
    return {
        "phase": PHASE,
        "group": group,
        "name": name,
        "model": "sync",
        "protocol": protocol,
        "mode": mode,
        "payload": payload,
        "conns": conns,
        "workers": 5,
        "depth": depth,
        "rate": rate,
        "rep": rep,
    }


def build_cases(reps):
    cases = []
    for rep in range(1, reps + 1):
        # Proof points: server is observed at ~400% while the client still
        # has CPU headroom.
        cases.extend([
            make_case("proof", "pingpong", "raw", 65536, 100, 1, 0, rep),
            make_case("proof", "pingpong", "raw", 65536, 500, 1, 0, rep),
            make_case("proof", "frame-single", "frame", 65536, 100, 1, 0, rep),
            make_case("proof", "frame-single", "frame", 65536, 500, 1, 0, rep),
            make_case("proof", "pingpong", "raw", 16384, 500, 1, 0, rep),
            make_case("proof", "frame-single", "frame", 16384, 500, 1, 0, rep),
        ])
        # Controls: server is below the 4-sub ceiling, or the client is the
        # limiting side.  These keep the proof from over-generalising.
        cases.extend([
            make_case("control", "raw-open", "raw", 11, 200, 64, 3000000, rep),
            make_case("control", "raw-open", "raw", 16384, 200, 32, 250000, rep),
            make_case("control", "raw-open", "raw", 65536, 200, 8, 70000, rep),
        ])
    return cases


def make_server_args(case, port, case_dir):
    args = [
        "--port", str(port), "--sub", "4",
        "--model", "sync", "--workers", "4",
        "--main-cpu", bc.SERVER_MAIN_CPU,
        "--sub-cpus", bc.SERVER_SUB_CPUS,
        "--protocol", case["protocol"],
        "--stats-file", str(case_dir / "server_stats.jsonl"),
    ]
    if case["protocol"] == "frame":
        args += ["--frame-size", str(case["payload"])]
    return args


def make_client_args(case, port, case_dir, args):
    client_args = [
        "--host", "127.0.0.1", "--port", str(port),
        "--mode", case["mode"], "--conns", str(case["conns"]),
        "--workers", str(args.workers), "--payload", str(case["payload"]),
        "--depth", str(case["depth"]),
        "--warmup", str(args.warmup), "--duration", str(args.duration),
        "--timeout", "5", "--client-cpus", args.client_cpus,
        "--main-cpu", str(args.main_cpu),
        "--out", str(case_dir / "client"),
    ]
    if case["rate"] > 0:
        client_args += ["--rate", str(case["rate"])]
    return client_args


def read_server_stats(case_dir):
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


def numeric(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def stats_summary(rows, result=None):
    if result:
        start = result.get("measure_start_ns")
        end = result.get("measure_end_ns")
        if isinstance(start, (int, float)) and isinstance(end, (int, float)):
            selected = [
                row for row in rows
                if isinstance(row.get("ts_ns"), (int, float))
                and start <= row["ts_ns"] <= end
            ]
            if selected:
                rows = selected
    if not rows:
        return {"server_cpu_pct": "", "server_cpu_pct_max": "",
                "server_rss_mb": "", "server_fds": ""}
    cpu = [numeric(row.get("process_cpu_pct")) for row in rows]
    cpu = [value for value in cpu if value is not None]
    rss = [numeric(row.get("rss_mb")) for row in rows]
    rss = [value for value in rss if value is not None]
    fds = [numeric(row.get("fds")) for row in rows]
    fds = [value for value in fds if value is not None]
    return {
        "server_cpu_pct": sum(cpu) / len(cpu) if cpu else "",
        "server_cpu_pct_max": max(cpu) if cpu else "",
        "server_rss_mb": max(rss) if rss else "",
        "server_fds": max(fds) if fds else "",
    }


def run_one(case, outdir, port, args):
    case_dir = Path(outdir) / case["name"]
    case_dir.mkdir(parents=True, exist_ok=True)

    server_cmd = ["taskset", "-c", SERVER_CPUS, str(bc.SERVER_BIN)]
    server_cmd += make_server_args(case, port, case_dir)
    client_cmd = ["taskset", "-c", args.client_cpus, str(bc.CLIENT_BIN)]
    client_cmd += make_client_args(case, port, case_dir, args)

    (case_dir / "cmd.txt").write_text(
        "server: " + " ".join(server_cmd) + "\n"
        "client: " + " ".join(client_cmd) + "\n"
        f"monitor: per_cpu_monitor.py (interval={args.monitor_interval}s, "
        f"cpu={args.monitor_cpu})\n"
    )
    bc.log("server: " + " ".join(server_cmd))
    bc.log("client: " + " ".join(client_cmd))

    server_log = open(case_dir / "server.log", "w")
    server = subprocess.Popen(server_cmd, stdout=server_log,
                              stderr=subprocess.STDOUT)
    time.sleep(1.5)
    if server.poll() is not None:
        server_log.close()
        raise RuntimeError(f"server exited early: {server.returncode}")

    monitor = None
    client_output = ""
    rc = 1
    try:
        client = subprocess.Popen(client_cmd, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, text=True)
        monitor = CpuMonitor(server.pid, case_dir, client.pid,
                             args.monitor_interval, args.monitor_cpu)
        monitor.start()
        client_output, _ = client.communicate()
        rc = client.returncode
    finally:
        if monitor is not None:
            monitor.stop()
        server.terminate()
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
        server_log.close()

    (case_dir / "client_stdout.log").write_text(client_output)
    result = {}
    result_path = case_dir / "client" / "client_result.json"
    if result_path.is_file():
        try:
            result = json.loads(result_path.read_text())
        except json.JSONDecodeError:
            pass

    (case_dir / "run.json").write_text(json.dumps({
        "name": case["name"],
        "server_cmd": server_cmd,
        "client_cmd": client_cmd,
        "client_returncode": rc,
        "result": result,
        "cpu_samples": str(case_dir / "cpu_samples.jsonl"),
    }, indent=2))
    return {
        "name": case["name"],
        "returncode": rc,
        "result": result,
        "server_stats": stats_summary(read_server_stats(case_dir), result),
        "cpu_samples": str(case_dir / "cpu_samples.jsonl"),
    }
def make_row(case, item, args):
    result = item.get("result", {}) or {}
    stats = item.get("server_stats", {}) or {}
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
    row["cpu_samples"] = item.get("cpu_samples", "")

    notes = []
    if row["returncode"] != 0:
        notes.append("client_returncode")
    if result.get("errors", 0):
        notes.append("errors")
    if result.get("timeouts", 0):
        notes.append("timeouts")
    qps_ratio = numeric(result.get("qps_ratio")) or 0.0
    if case["rate"] > 0 and qps_ratio < 0.98:
        notes.append("qps_ratio<0.98")
    if result.get("client_limited") is True:
        notes.append("client_limited")
    rss = numeric(stats.get("server_rss_mb")) or 0.0
    if rss > args.rss_limit_mb:
        notes.append("server_rss_high")
    row["valid"] = not notes
    row["notes"] = ",".join(notes)
    return row


def write_table(path, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=RESULT_FIELDS,
                                extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def write_summary(rows, outdir):
    valid = sum(1 for row in rows if row["valid"])
    summary = {
        "total": len(rows),
        "valid": valid,
        "invalid": len(rows) - valid,
        "by_group": {},
    }
    for row in rows:
        bucket = summary["by_group"].setdefault(
            row["group"], {"total": 0, "valid": 0})
        bucket["total"] += 1
        bucket["valid"] += int(bool(row["valid"]))
    (Path(outdir) / "summary.json").write_text(json.dumps(summary, indent=2))
    return summary


def write_analysis(outdir):
    try:
        import analyze_server_boundary
        analyze_server_boundary.write_reports(outdir)
        bc.log("analysis: cpu_results.csv / cpu_summary.md")
    except Exception as exc:
        bc.log(f"analysis skipped: {exc}")


def main():
    args = parse_args()
    if args.reps <= 0:
        raise SystemExit("--reps must be > 0")
    bc.raise_nofile()
    if args.out:
        outdir = Path(args.out)
        outdir.mkdir(parents=True, exist_ok=True)
    else:
        outdir = bc.timestamp_dir("server_boundary", args.base or None)

    cases = build_cases(args.reps)
    plan = {"args": vars(args), "cases": cases}
    (outdir / "plan.json").write_text(json.dumps(plan, indent=2))
    bc.log(f"planned {len(cases)} cases -> {outdir}")

    if args.dry_run:
        for case in cases[:12]:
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
                            "server_stats": stats_summary(
                                read_server_stats(case_dir),
                                saved.get("result", {})),
                            "cpu_samples": saved.get(
                                "cpu_samples",
                                str(case_dir / "cpu_samples.jsonl")),
                        }
                        rows.append(make_row(case, item, args))
                        write_table(outdir / "results.csv", rows)
                        bc.log("  resumed")
                        port += 1
                        continue
                    except (OSError, json.JSONDecodeError):
                        pass

                try:
                    item = run_one(case, outdir, port, args)
                except Exception as exc:
                    bc.log(f"  failed: {exc}")
                    item = {
                        "name": case["name"], "returncode": 1,
                        "result": {}, "server_stats": {},
                        "cpu_samples": "",
                    }
                row = make_row(case, item, args)
                rows.append(row)
                write_table(outdir / "results.csv", rows)
                bc.log(
                    f"  valid={row['valid']} goodput={row['goodput_qps']} "
                    f"ratio={row['qps_ratio']} p99={row['lat_planned_p99_us']} "
                    f"client={row['client_cpu_util']} "
                    f"server={row['server_cpu_pct']} notes={row['notes']}"
                )
                port += 1
    except Exception as exc:
        bc.log(f"server-boundary run aborted: {exc}")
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