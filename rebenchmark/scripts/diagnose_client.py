#!/usr/bin/env python3
"""Directional client-side bottleneck diagnosis.

Compares send-only (server --sink) with real echo, and 11B with 16KiB.
This is a diagnostic run, not a formal benchmark: CPU frequency is not
locked because the current non-root session cannot write cpufreq.
"""

import argparse
import csv
import json
import sys
from pathlib import Path

import bench_common as bc

FIELDS = [
    "name", "kind", "payload", "conns", "workers", "rate", "mode",
    "actual_send_rate", "goodput_qps", "qps_ratio",
    "lat_planned_p99_us", "client_cpu_cores", "client_cpu_util",
    "backpressure", "backpressure_ratio", "errors", "timeouts",
    "returncode",
]

DEPTH = {11: 64, 16384: 32, 65536: 8}

CASES = [
    # name, kind, payload, conns, workers, rate, mode
    ("sink_send_11b_600k", "sink", 11, 200, 5, 600000, "raw-open"),
    ("sink_send_11b_1m", "sink", 11, 200, 5, 1000000, "raw-open"),
    ("sink_send_11b_1.2m", "sink", 11, 200, 5, 1200000, "raw-open"),
    ("echo_11b_600k", "echo", 11, 200, 5, 600000, "raw-open"),
    ("echo_11b_700k", "echo", 11, 200, 5, 700000, "raw-open"),
    ("echo_11b_800k", "echo", 11, 200, 5, 800000, "raw-open"),
    ("echo_11b_1m", "echo", 11, 200, 5, 1000000, "raw-open"),
    ("echo_11b_1.2m", "echo", 11, 200, 5, 1200000, "raw-open"),
    ("echo_11b_1.5m", "echo", 11, 200, 5, 1500000, "raw-open"),
    ("echo_11b_2m", "echo", 11, 200, 5, 2000000, "raw-open"),
    ("echo_11b_3m", "echo", 11, 200, 5, 3000000, "raw-open"),
    ("sink_send_16k_250k", "sink", 16384, 200, 5, 250000, "raw-open"),
    ("echo_16k_250k", "echo", 16384, 200, 5, 250000, "raw-open"),
]


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--out", default="",
                   help="output directory; default analysis/client_diag/<ts>")
    p.add_argument("--warmup", type=int, default=10)
    p.add_argument("--duration", type=int, default=30)
    p.add_argument("--port", type=int, default=17800)
    p.add_argument("--cases", default="",
                   help="comma-separated case names; default all")
    p.add_argument("--worker-weights", default="",
                   help="per-worker shares, e.g. 3,1,1,1,1")
    p.add_argument("--client-cpus", default=bc.CLIENT_CPUS,
                   help="client worker CPUs, e.g. 16,17,18,19")
    p.add_argument("--process-cpus", default="",
                   help="client process/taskset CPUs; default same as --client-cpus")
    p.add_argument("--server-cpus", default=bc.SERVER_CPUS,
                   help="server taskset CPUs; default benchmark server set")
    p.add_argument("--server-model", default="sync",
                   choices=["sync", "async"], help="server model")
    p.add_argument("--server-worker-cpus", default=bc.SERVER_WORKER_CPUS,
                   help="async server worker cpus (default 11,13,14,15)")
    p.add_argument("--workers", type=int, default=0,
                   help="override case worker count")
    p.add_argument("--main-cpu", type=int, default=bc.CLIENT_MAIN_CPU,
                   help="pin client main thread to this CPU (default E12)")
    return p.parse_args()


def make_args(case, port, case_dir, args):
    _, kind, payload, conns, workers, rate, mode = case
    if args.workers:
        workers = args.workers
    server_args = [
        "--port", str(port), "--sub", "4", "--model", args.server_model,
        "--workers", "4", "--protocol", "raw",
        "--stats-file", str(case_dir / "server_stats.jsonl"),
    ]
    if args.server_worker_cpus:
        server_args += ["--worker-cpus", args.server_worker_cpus]
    client_args = [
        "--host", "127.0.0.1", "--port", str(port),
        "--mode", mode, "--conns", str(conns),
        "--workers", str(workers), "--payload", str(payload),
        "--rate", str(rate), "--depth", str(DEPTH[payload]),
        "--warmup", str(args.warmup), "--duration", str(args.duration),
        "--timeout", "5", "--client-cpus", args.client_cpus,
        "--out", str(case_dir / "client"),
    ]
    if args.worker_weights:
        client_args += ["--worker-weights", args.worker_weights]
    if args.main_cpu >= 0:
        client_args += ["--main-cpu", str(args.main_cpu)]
    if kind == "sink":
        server_args.append("--sink")
        client_args.append("--sink")
    return server_args, client_args


def read_row(case, item, args):
    result = item.get("result", {}) or {}
    _, kind, payload, conns, workers, rate, mode = case
    if args.workers:
        workers = args.workers
    return {
        "name": case[0], "kind": kind, "payload": payload,
        "conns": conns, "workers": workers, "rate": rate, "mode": mode,
        "actual_send_rate": result.get("actual_send_rate", ""),
        "goodput_qps": result.get("goodput_qps", ""),
        "qps_ratio": result.get("qps_ratio", ""),
        "lat_planned_p99_us": result.get("lat_planned_p99_us", ""),
        "client_cpu_cores": result.get("client_cpu_cores", ""),
        "client_cpu_util": result.get("client_cpu_util", ""),
        "backpressure": result.get("backpressure", ""),
        "backpressure_ratio": result.get("backpressure_ratio", ""),
        "errors": result.get("errors", ""),
        "timeouts": result.get("timeouts", ""),
        "returncode": item.get("returncode", 1),
    }


def main():
    args = parse_args()
    outdir = Path(args.out) if args.out else (
        bc.REBENCH_DIR / "analysis" / "client_diag" /
        bc.datetime.now().strftime("%Y%m%d_%H%M%S"))
    outdir.mkdir(parents=True, exist_ok=True)
    wanted = {x.strip() for x in args.cases.split(",") if x.strip()}
    cases = [c for c in CASES if not wanted or c[0] in wanted]
    rows = []
    port = args.port
    for case in cases:
        case_dir = outdir / case[0]
        case_dir.mkdir(parents=True, exist_ok=True)
        server_args, client_args = make_args(case, port, case_dir, args)
        bc.log(f"diagnose {case[0]}")
        item = bc.run_case(case[0], outdir, server_args, client_args,
                           server_cpus=args.server_cpus,
                           client_cpus=args.process_cpus or args.client_cpus)
        row = read_row(case, item, args)
        rows.append(row)
        with open(outdir / "diag.csv", "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(rows)
        print(json.dumps(row, ensure_ascii=False), flush=True)
        port += 1
    (outdir / "diag.json").write_text(json.dumps(rows, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())