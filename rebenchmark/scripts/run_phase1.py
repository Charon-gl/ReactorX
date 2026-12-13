#!/usr/bin/env python3
"""One-shot formal benchmark runner: A1 -> A2 -> A3 -> B1 -> B2."""

import argparse
import csv
import json
import sys
from pathlib import Path

import bench_common as bc

PAYLOADS = (11, 16384, 65536)
PAYLOAD_LABEL = {11: "11b", 16384: "16k", 65536: "64k"}
DEPTH = {11: 64, 16384: 32, 65536: 8}

# 5E client keeps 11B above 3M QPS in the unlocked diagnostic.
# A2 now has to probe the server plateau, not the old ~650K client ceiling.
A2_RATES = {
    11: (300000, 600000, 1000000, 1500000, 2000000, 3000000),
    16384: (50000, 100000, 150000, 200000, 250000, 300000, 400000),
    65536: (10000, 20000, 30000, 40000, 50000, 60000, 70000, 100000),
}

A3_RATES = {
    11: (1000000, 2000000, 3000000),
    16384: (150000, 200000, 250000),
    65536: (30000, 50000, 70000),
}

B2_RATES = {
    11: (300000, 1000000, 2000000),
    16384: (50000, 150000, 250000),
    65536: (40000, 60000, 100000),
}

B2_DEPTHS = {
    11: (1, 4, 16, 64),
    16384: (1, 4, 16),
    65536: (1, 4, 16),
}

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
    "server_cpu_pct", "server_rss_mb", "server_fds", "worker_queue_max",
    "returncode", "valid", "notes",
]


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="", help="base output directory")
    p.add_argument("--out", default="",
                   help="exact formal directory (for --resume)")
    p.add_argument("--port", type=int, default=17600)
    p.add_argument("--warmup", type=int, default=10)
    p.add_argument("--duration", type=int, default=30)
    p.add_argument("--workers", type=int, default=5)
    p.add_argument("--worker-weights", default="",
                   help="per-worker shares; empty = equal 5E sharding")
    p.add_argument("--client-cpus", default=bc.CLIENT_CPUS,
                   help="client CPU set; default 12,16,17,18,19 (5E)")
    p.add_argument("--main-cpu", type=int, default=bc.CLIENT_MAIN_CPU,
                   help="pin client main thread; 12 shares non-SMT E12 with worker 0")
    p.add_argument("--reps", type=int, default=1,
                   help="screen repetitions for A1/B1/B2 (default 1)")
    p.add_argument("--a2-reps", type=int, default=1)
    p.add_argument("--a3-reps", type=int, default=1,
                   help="screen repetitions for A3 (use 3 for statistical run)")
    p.add_argument("--phases", default="A1,A2,A3,B1,B2")
    p.add_argument("--rss-limit-mb", type=int, default=4096,
                   help="mark result invalid if server RSS exceeds this")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--resume", action="store_true",
                   help="skip cases that already have run.json")
    p.add_argument("--no-analyze", action="store_true",
                   help="do not write summary.md/summary_median.json")
    return p.parse_args()


def make_case(phase, group, model, protocol, mode, payload, conns,
              depth, rate, rep):
    rate_tag = f"{int(rate // 1000)}k" if rate else "0"
    name = (
        f"{phase.lower()}_{group}_{model}_{PAYLOAD_LABEL[payload]}"
        f"_c{conns}_d{depth}_r{rate_tag}_rep{rep}"
    )
    return {
        "phase": phase, "group": group, "name": name,
        "model": model, "protocol": protocol, "mode": mode,
        "payload": payload, "conns": conns, "workers": 0,
        "depth": depth, "rate": rate, "rep": rep,
    }


def build_cases(args):
    wanted = {item.strip().upper() for item in args.phases.split(",") if item.strip()}
    cases = []

    if "A1" in wanted:
        for model in ("sync", "async"):
            for payload in PAYLOADS:
                conns_list = (1, 100, 500, 800) if payload == 11 else (1, 100, 500)
                for conns in conns_list:
                    for rep in range(1, args.reps + 1):
                        cases.append(make_case(
                            "A1", "raw_pingpong", model, "raw", "pingpong",
                            payload, conns, 1, 0, rep))

    if "A2" in wanted:
        for model in ("sync", "async"):
            for payload in PAYLOADS:
                for rate in A2_RATES[payload]:
                    for rep in range(1, args.a2_reps + 1):
                        cases.append(make_case(
                            "A2", "raw_saturation", model, "raw", "raw-open",
                            payload, 200, DEPTH[payload], rate, rep))

    if "A3" in wanted:
        for model in ("sync", "async"):
            for payload in PAYLOADS:
                for rate in A3_RATES[payload]:
                    for rep in range(1, args.a3_reps + 1):
                        cases.append(make_case(
                            "A3", "raw_slo", model, "raw", "raw-open",
                            payload, 200, DEPTH[payload], rate, rep))

    if "B1" in wanted:
        for model in ("sync", "async"):
            for payload in PAYLOADS:
                for conns in (10, 100, 500):
                    for rep in range(1, args.reps + 1):
                        cases.append(make_case(
                            "B1", "frame_single", model, "frame", "frame-single",
                            payload, conns, 1, 0, rep))

    if "B2" in wanted:
        for model in ("sync", "async"):
            for payload in PAYLOADS:
                conns = 50 if payload == 65536 else 100
                for depth in B2_DEPTHS[payload]:
                    for rate in B2_RATES[payload]:
                        for rep in range(1, args.reps + 1):
                            cases.append(make_case(
                                "B2", "frame_pipeline", model, "frame",
                                "frame-pipeline", payload, conns, depth,
                                rate, rep))

    for case in cases:
        case["workers"] = args.workers
    return cases


def make_server_args(case, port, case_dir):
    args = [
        "--port", str(port), "--sub", "4",
        "--model", case["model"], "--workers", "4",
        "--main-cpu", bc.SERVER_MAIN_CPU,
        "--sub-cpus", bc.SERVER_SUB_CPUS,
        "--protocol", case["protocol"],
        "--stats-file", str(case_dir / "server_stats.jsonl"),
    ]
    if case["model"] == "async":
        # Keep P10 free: client main is on non-SMT E12.  The async worker
        # on P11 therefore has an idle sibling, not a client thread peer.
        args += ["--worker-cpus", bc.SERVER_WORKER_CPUS]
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
    if args.worker_weights:
        client_args += ["--worker-weights", args.worker_weights]
    return client_args


def read_server_stats(case_dir):
    path = Path(case_dir) / "server_stats.jsonl"
    if not path.is_file():
        return {}
    last = None
    try:
        for line in path.read_text().splitlines():
            if line.strip():
                last = json.loads(line)
    except (OSError, json.JSONDecodeError):
        return {}
    return last or {}


def make_row(case, item, server_stats, args):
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

    row["server_cpu_pct"] = server_stats.get("process_cpu_pct", "")
    row["server_rss_mb"] = server_stats.get("rss_mb", "")
    row["server_fds"] = server_stats.get("fds", "")
    queue_max = server_stats.get("worker_queue_max", []) or []
    try:
        sane_queue = [value for value in queue_max
                      if isinstance(value, (int, float)) and value < 10**9]
        row["worker_queue_max"] = max(sane_queue) if sane_queue else 0
    except (TypeError, ValueError):
        row["worker_queue_max"] = ""

    row["returncode"] = item.get("returncode", 1)
    try:
        cpu_util = float(result.get("client_cpu_util") or 0.0)
        qps_ratio = float(result.get("qps_ratio") or 0.0)
        bp_ratio = float(result.get("backpressure_ratio") or 0.0)
    except (TypeError, ValueError):
        cpu_util = qps_ratio = bp_ratio = 0.0
    # 客户端自己已经区分了“忙轮询导致 CPU 饱和”和“发送不足”。
    # open-loop 模式下 CPU 接近 100% 不等于客户端限速，不能再拿
    # cpu_util>=0.90 当 client_limited，否则 5E 的 600K/2M/3M
    # 全都会被误判为无效。旧 client_result.json 没有该字段时才回退。
    if "client_limited" in result:
        client_limited = bool(result["client_limited"])
    else:
        # frame-pipeline 的 depth 窗口满导致的 backpressure 是模式本身。
        client_limited = (
            cpu_util >= 0.90
            or (case["rate"] > 0 and qps_ratio < 0.98)
            or (case["mode"] != "frame-pipeline" and bp_ratio > 0.01)
        )
    row["client_limited"] = client_limited

    notes = []
    if row["returncode"] != 0:
        notes.append("client_returncode")
    if result.get("errors", 0):
        notes.append("errors")
    if result.get("timeouts", 0):
        notes.append("timeouts")
    if client_limited:
        notes.append("client_limited")
    if case["rate"] > 0 and qps_ratio < 0.98:
        notes.append("qps_ratio<0.98")
    rss = server_stats.get("rss_mb")
    if isinstance(rss, (int, float)) and rss > args.rss_limit_mb:
        notes.append("server_rss_high")
    queue = row["worker_queue_max"]
    if isinstance(queue, (int, float)) and queue > 100000:
        notes.append("worker_queue_high")
    row["valid"] = not notes
    row["notes"] = ",".join(notes)
    return row


def write_table(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=RESULT_FIELDS,
                                extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def write_analysis(outdir):
    try:
        import analyze
        analyze.write_reports(outdir)
        bc.log("analysis: summary.md / summary_median.json")
    except Exception as exc:
        bc.log(f"analysis skipped: {exc}")


def summarize(rows, outdir):
    valid = sum(1 for row in rows if row.get("valid"))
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
        if row.get("valid"):
            bucket["valid"] += 1
    (outdir / "summary.json").write_text(json.dumps(summary, indent=2))
    return summary


def main():
    args = parse_args()
    bc.raise_nofile()
    if args.out:
        outdir = Path(args.out)
        outdir.mkdir(parents=True, exist_ok=True)
    else:
        outdir = bc.timestamp_dir("formal", args.base or None)
    cases = build_cases(args)
    plan = {"args": vars(args), "cases": cases}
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
            for idx, case in enumerate(cases, 1):
                case_dir = outdir / case["name"]
                case_dir.mkdir(parents=True, exist_ok=True)
                bc.log(f"[{idx}/{len(cases)}] {case['name']}")

                if args.resume and (case_dir / "run.json").is_file():
                    try:
                        saved = json.loads((case_dir / "run.json").read_text())
                        item = {
                            "name": case["name"],
                            "returncode": saved.get("client_returncode", 1),
                            "result": saved.get("result", {}),
                        }
                        rows.append(make_row(
                            case, item, read_server_stats(case_dir), args))
                        write_table(outdir / "results.csv", rows)
                        bc.log("  resumed")
                        port += 1
                        continue
                    except (OSError, json.JSONDecodeError):
                        pass

                server_args = make_server_args(case, port, case_dir)
                client_args = make_client_args(case, port, case_dir, args)
                try:
                    item = bc.run_case(case["name"], outdir, server_args,
                                       client_args,
                                       client_cpus=args.client_cpus)
                except Exception as exc:
                    bc.log(f"  failed: {exc}")
                    item = {
                        "name": case["name"], "returncode": 1,
                        "result": {}, "error": str(exc),
                    }
                row = make_row(case, item, read_server_stats(case_dir), args)
                rows.append(row)
                write_table(outdir / "results.csv", rows)
                bc.log(
                    f"  valid={row['valid']} goodput={row['goodput_qps']} "
                    f"ratio={row['qps_ratio']} cpu={row['client_cpu_util']} "
                    f"notes={row['notes']}"
                )
                port += 1
    except Exception as exc:
        bc.log(f"formal run aborted: {exc}")
        write_table(outdir / "results.csv", rows)
        summarize(rows, outdir)
        if not args.no_analyze:
            write_analysis(outdir)
        return 1

    write_table(outdir / "results.csv", rows)
    summary = summarize(rows, outdir)
    if not args.no_analyze:
        write_analysis(outdir)
    bc.log(f"output: {outdir}")
    bc.log(f"valid={summary['valid']} invalid={summary['invalid']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())