#!/usr/bin/env python3
"""Run a small sync/async smoke suite and save all raw outputs."""

import argparse
import json
import sys

import bench_common as bc


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="", help="base output directory")
    p.add_argument("--port", type=int, default=17300)
    p.add_argument("--warmup", type=int, default=10)
    p.add_argument("--duration", type=int, default=30)
    p.add_argument("--conns", type=int, default=100)
    p.add_argument("--workers", type=int, default=5)
    p.add_argument("--rate", type=float, default=200000.0)
    return p.parse_args()


def main():
    args = parse_args()
    bc.raise_nofile()
    outdir = bc.timestamp_dir("smoke", args.base or None)

    cases = [
        dict(name="sync_raw_pingpong_11b", model="sync", protocol="raw",
             mode="pingpong", rate=0.0, depth=1),
        dict(name="sync_raw_open_11b", model="sync", protocol="raw",
             mode="raw-open", rate=args.rate, depth=32),
        dict(name="async_raw_pingpong_11b", model="async", protocol="raw",
             mode="pingpong", rate=0.0, depth=1),
        dict(name="async_frame_pipeline_11b", model="async", protocol="frame",
             mode="frame-pipeline", rate=100000.0, depth=16),
    ]

    results = []
    port = args.port
    try:
        with bc.CpuLock(outdir):
            for case in cases:
                case_dir = outdir / case["name"]
                case_dir.mkdir(parents=True, exist_ok=True)
                server_args = [
                    "--port", str(port), "--sub", "4",
                    "--model", case["model"], "--workers", "4",
                    "--main-cpu", bc.SERVER_MAIN_CPU,
                    "--sub-cpus", bc.SERVER_SUB_CPUS,
                    "--protocol", case["protocol"],
                    "--stats-file", str(case_dir / "server_stats.jsonl"),
                ]
                if case["model"] == "async":
                    server_args += ["--worker-cpus", bc.SERVER_WORKER_CPUS]
                if case["protocol"] == "frame":
                    server_args += ["--frame-size", "11"]

                client_args = [
                    "--host", "127.0.0.1", "--port", str(port),
                    "--mode", case["mode"], "--conns", str(args.conns),
                    "--workers", str(args.workers), "--payload", "11",
                    "--depth", str(case["depth"]),
                    "--warmup", str(args.warmup), "--duration", str(args.duration),
                    "--timeout", "5",
                    "--client-cpus", bc.CLIENT_CPUS,
                    "--main-cpu", str(bc.CLIENT_MAIN_CPU),
                    "--out", str(case_dir / "client"),
                ]
                if case["rate"] > 0:
                    client_args += ["--rate", str(case["rate"])]

                try:
                    result = bc.run_case(case["name"], outdir, server_args,
                                         client_args)
                    results.append(result)
                except Exception as exc:
                    bc.log(f"case {case['name']} failed: {exc}")
                    results.append({"name": case["name"], "returncode": 1,
                                    "error": str(exc), "result": {}})
                port += 1
    except Exception as exc:
        bc.log(f"smoke aborted: {exc}")
        return 1

    (outdir / "summary.json").write_text(json.dumps(results, indent=2))
    bc.log(f"output: {outdir}")

    failed = []
    for item in results:
        result = item.get("result", {})
        if item.get("returncode", 1) != 0:
            failed.append(item["name"])
        elif result.get("errors", 0) != 0 or result.get("timeouts", 0) != 0:
            failed.append(item["name"])

    if failed:
        bc.log("failed cases: " + ", ".join(failed))
        return 1
    bc.log("all smoke cases passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())