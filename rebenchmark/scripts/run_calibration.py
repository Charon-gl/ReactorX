#!/usr/bin/env python3
"""Client capacity calibration: sink send ceiling or real echo ceiling."""

import argparse
import csv
import json
import sys

import bench_common as bc


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="", help="base output directory")
    p.add_argument("--port", type=int, default=17400)
    p.add_argument("--warmup", type=int, default=10)
    p.add_argument("--duration", type=int, default=30)
    p.add_argument("--conns", type=int, default=200)
    p.add_argument("--mode", choices=("sink", "echo"), default="sink",
                   help="sink=only measure send capacity; echo=real echo server")
    p.add_argument("--workers", default="1,2,4,5",
                   help="sink mode: comma-separated worker counts")
    p.add_argument("--echo-workers", type=int, default=5,
                   help="echo mode: client worker count")
    return p.parse_args()


def main():
    args = parse_args()
    bc.raise_nofile()
    label = "calibration_echo" if args.mode == "echo" else "calibration"
    outdir = bc.timestamp_dir(label, args.base or None)
    worker_counts = [int(item) for item in args.workers.split(",") if item]

    if args.mode == "sink":
        cases = []
        for spec in (
            {"payload": 11, "per_worker_rate": 400000.0, "depth": 64},
            {"payload": 16384, "per_worker_rate": 100000.0, "depth": 32},
            {"payload": 65536, "per_worker_rate": 20000.0, "depth": 8},
        ):
            for workers in worker_counts:
                cases.append((spec["payload"], workers,
                              spec["per_worker_rate"] * workers, spec["depth"]))
    else:
        cases = []
        for spec in (
            {"payload": 11, "rates": (200000, 300000, 400000, 500000), "depth": 64},
            {"payload": 16384, "rates": (100000, 150000, 200000, 250000), "depth": 32},
            {"payload": 65536, "rates": (20000, 30000, 40000, 50000), "depth": 8},
        ):
            for rate in spec["rates"]:
                cases.append((spec["payload"], args.echo_workers, rate, spec["depth"]))

    rows = []
    port = args.port
    try:
        with bc.CpuLock(outdir):
            for payload, workers, rate, depth in cases:
                if args.mode == "sink":
                    name = f"raw_sink_{payload}b_w{workers}"
                else:
                    name = f"raw_echo_{payload}b_r{int(rate // 1000)}k_w{workers}"
                case_dir = outdir / name
                case_dir.mkdir(parents=True, exist_ok=True)

                server_args = [
                    "--port", str(port), "--sub", "4",
                    "--model", "sync", "--workers", "4",
                    "--main-cpu", bc.SERVER_MAIN_CPU,
                    "--sub-cpus", bc.SERVER_SUB_CPUS,
                    "--protocol", "raw",
                    "--stats-file", str(case_dir / "server_stats.jsonl"),
                ]
                client_args = [
                    "--host", "127.0.0.1", "--port", str(port),
                    "--mode", "raw-open",
                    "--conns", str(args.conns), "--workers", str(workers),
                    "--payload", str(payload), "--rate", str(rate),
                    "--depth", str(depth),
                    "--warmup", str(args.warmup),
                    "--duration", str(args.duration),
                    "--timeout", "5",
                    "--client-cpus", bc.CLIENT_CPUS,
                    "--main-cpu", str(bc.CLIENT_MAIN_CPU),
                    "--out", str(case_dir / "client"),
                ]
                if args.mode == "sink":
                    server_args.append("--sink")
                    client_args.append("--sink")

                try:
                    item = bc.run_case(name, outdir, server_args, client_args)
                except Exception as exc:
                    bc.log(f"case {name} failed: {exc}")
                    rows.append({"name": name, "payload": payload,
                                 "workers": workers, "offered_rate": rate,
                                 "error": str(exc)})
                    port += 1
                    continue

                result = item.get("result", {})
                row = {
                    "name": name,
                    "payload": payload,
                    "workers": workers,
                    "offered_rate": result.get("offered_rate", rate),
                    "actual_send_rate": result.get("actual_send_rate", 0),
                    "send_ratio": (
                        result.get("actual_send_rate", 0) / rate if rate else 0
                    ),
                    "goodput_qps": result.get("goodput_qps", 0),
                    "qps_ratio": result.get("qps_ratio", 0),
                    "lat_planned_p99_us": result.get("lat_planned_p99_us", 0),
                    "client_cpu_cores": result.get("client_cpu_cores", 0),
                    "client_cpu_util": result.get("client_cpu_util", 0),
                    "client_limited": result.get("client_limited", None),
                    "backpressure": result.get("backpressure", 0),
                    "backpressure_ratio": result.get("backpressure_ratio", 0),
                    "send_queue_max": result.get("send_queue_max", 0),
                    "client_lag_max_us": result.get("client_lag_max_us", 0),
                    "errors": result.get("errors", 0),
                    "timeouts": result.get("timeouts", 0),
                    "returncode": item.get("returncode", 1),
                }
                rows.append(row)
                port += 1
    except Exception as exc:
        bc.log(f"calibration aborted: {exc}")
        return 1

    fields = [
        "name", "payload", "workers", "offered_rate", "actual_send_rate",
        "send_ratio", "goodput_qps", "qps_ratio", "lat_planned_p99_us",
        "client_cpu_cores", "client_cpu_util", "client_limited",
        "backpressure", "backpressure_ratio", "send_queue_max", "client_lag_max_us",
        "errors", "timeouts", "returncode", "error",
    ]
    with open(outdir / "calibration.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    (outdir / "summary.json").write_text(json.dumps(rows, indent=2))
    bc.log(f"output: {outdir}")

    for row in rows:
        bc.log(
            f"{row['name']}: actual={row.get('actual_send_rate', 0):.0f} "
            f"offered={row.get('offered_rate', 0):.0f} "
            f"ratio={row.get('send_ratio', 0):.3f} "
            f"cpu={row.get('client_cpu_util', 0):.2f} "
            f"limited={row.get('client_limited')} "
            f"errors={row.get('errors', 0)}"
        )

    failed = any(row.get("errors", 0) or row.get("timeouts", 0)
                 or row.get("returncode", 1) != 0 or row.get("error")
                 for row in rows)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())