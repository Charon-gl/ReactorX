#!/usr/bin/env python3
"""One-round client process-model experiment.

This is deliberately separate from rebenchmark/scripts/run_phase1.py.

Configs
-------
4e_multi:
    4 client processes, one per E core (E16, E17, E18, E19).
    Each process has one worker and the same E core for its main thread.
    Async server workers use E12-E15, so there is no client/server
    hyperthread pair and no E-core oversubscription.

5e_single:
    One client process with five workers on E12,E16-E19.
    Async server workers use P11,E13-E15.
    Client main sleeps on E12; P10 stays idle.

The script does NOT lock CPU frequency. Run it under the same sudo/locked
environment used for calibration:

    sudo python3 rebenchmark/experiments/client_4e_multi/run_single_round.py \
        --configs 4e_multi,5e_single --models sync,async \
        --rates 600000,1000000,2000000,3000000

Each case is one measurement only. Per-process client results are kept,
then a small aggregation step runs after the server has stopped. The
aggregation process is pinned to P10, which is otherwise idle.

The output root gets an env.json snapshot at start and end: governor,
no_turbo, boost, and per-CPU frequency/topology.  This is required to
tell a locked run from a powersave run afterwards.
"""

import argparse
import csv
import json
import os
import platform
import signal
import socket
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

EXPERIMENT_DIR = Path(__file__).resolve().parent
REBENCH_DIR = EXPERIMENT_DIR.parents[1]
SERVER_BIN = REBENCH_DIR / "build" / "rx_bench_server"
CLIENT_BIN = REBENCH_DIR / "build" / "rx_bench_client"

CONFIGS = {
    "4e_multi": {
        "client_shards": [
            {"cpus": "16", "main": 16, "workers": 1},
            {"cpus": "17", "main": 17, "workers": 1},
            {"cpus": "18", "main": 18, "workers": 1},
            {"cpus": "19", "main": 19, "workers": 1},
        ],
        "server_sync_cpus": "0,2,4,6,8",
        "server_async_cpus": "0,2,4,6,8,12,13,14,15",
        "server_worker_cpus": "12,13,14,15",
        "stats_cpu": 10,
        "description": "4 client processes x 1 worker on E16-E19",
    },
    "5e_single": {
        "client_shards": [
            {"cpus": "12,16,17,18,19", "main": 12, "workers": 5},
        ],
        "server_sync_cpus": "0,2,4,6,8",
        "server_async_cpus": "0,2,4,6,8,11,13,14,15",
        "server_worker_cpus": "11,13,14,15",
        "stats_cpu": 10,
        "description": "1 client process x 5 workers on E12,E16-E19",
    },
}

RESULT_FIELDS = [
    "config", "model", "payload", "conns", "depth", "offered_rate",
    "actual_send_rate", "goodput_qps", "qps_ratio",
    "planned_p99_us", "planned_p99_max_us", "actual_p99_us",
    "client_cpu_cores", "client_cpu_util", "max_worker_cpu",
    "cpu_saturated", "client_limited", "backpressure",
    "backpressure_ratio", "send_queue_max", "client_lag_max_us",
    "errors", "timeouts", "returncode", "server_cpu_pct",
    "server_rss_mb", "processes", "stats_cpu", "notes",
]


def log(message):
    print(f"[multiproc] {message}", flush=True)


def parse_csv_list(text, cast=str):
    return [cast(item.strip()) for item in text.split(",") if item.strip()]


def port_ready(port, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                return True
        except OSError:
            time.sleep(0.05)
    return False


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, json.JSONDecodeError):
        return {}


def read_last_jsonl(path):
    last = {}
    try:
        for line in Path(path).read_text().splitlines():
            if line.strip():
                last = json.loads(line)
    except (OSError, json.JSONDecodeError):
        pass
    return last


def read_sysfs(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return ""


def capture_env():
    """Snapshot the CPU frequency state so a run can be classified later."""
    cpu_root = Path("/sys/devices/system/cpu")
    cpus = {}
    for cpu_dir in sorted(cpu_root.glob("cpu[0-9]*")):
        cpu = cpu_dir.name[3:]
        freq_dir = cpu_dir / "cpufreq"
        cpus[cpu] = {
            "cur_freq": read_sysfs(freq_dir / "scaling_cur_freq"),
            "min_freq": read_sysfs(freq_dir / "scaling_min_freq"),
            "max_freq": read_sysfs(freq_dir / "scaling_max_freq"),
            "thread_siblings": read_sysfs(
                cpu_dir / "topology" / "thread_siblings_list"),
        }
    return {
        "captured_at": datetime.now().isoformat(timespec="seconds"),
        "kernel": platform.release(),
        "governor": read_sysfs(cpu_root / "cpu0/cpufreq/scaling_governor"),
        "no_turbo": read_sysfs(cpu_root / "intel_pstate/no_turbo"),
        "boost": read_sysfs(cpu_root / "cpufreq/boost"),
        "cpus": cpus,
    }


def split_even(total, count):
    base, rem = divmod(int(total), int(count))
    return [base + (1 if i < rem else 0) for i in range(count)]


def split_rate(total, count):
    return [float(total) / float(count)] * int(count)


def make_server_cmd(config, model, port, case_dir):
    server_cpus = (config["server_async_cpus"] if model == "async"
                   else config["server_sync_cpus"])
    cmd = [
        "taskset", "-c", server_cpus, str(SERVER_BIN),
        "--port", str(port), "--sub", "4", "--model", model,
        "--workers", "4", "--protocol", "raw",
        "--main-cpu", "0", "--sub-cpus", "2,4,6,8",
        "--stats-file", str(case_dir / "server_stats.jsonl"),
    ]
    if model == "async":
        cmd += ["--worker-cpus", config["server_worker_cpus"]]
    return cmd


def make_client_cmd(shard, port, case_dir, index, conns, rate, args):
    return [
        "taskset", "-c", shard["cpus"], str(CLIENT_BIN),
        "--host", "127.0.0.1", "--port", str(port),
        "--mode", "raw-open", "--conns", str(conns),
        "--workers", str(shard["workers"]), "--payload", str(args.payload),
        "--rate", str(rate), "--depth", str(args.depth),
        "--warmup", str(args.warmup), "--duration", str(args.duration),
        "--timeout", "5",
        "--client-cpus", shard["cpus"],
        "--main-cpu", str(shard["main"]),
        "--out", str(case_dir / f"p{index}"),
    ]


def stop_process(proc, name, timeout=5.0):
    if proc is None or proc.poll() is not None:
        return
    log(f"stopping {name} pid={proc.pid}")
    proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=2.0)
def aggregate(config_name, config, model, case_dir, args,
              client_results, client_returncodes):
    completed_total = sum(int(item.get("completed", 0) or 0)
                          for item in client_results)
    p99_weighted = 0.0
    p99_max = 0.0
    if completed_total:
        for item in client_results:
            completed = int(item.get("completed", 0) or 0)
            p99_weighted += (
                float(item.get("lat_planned_p99_us", 0.0) or 0.0) * completed)
            p99_max = max(
                p99_max, float(item.get("lat_planned_p99_us", 0.0) or 0.0))
        p99_weighted /= completed_total

    offered = sum(float(item.get("offered_rate", 0.0) or 0.0)
                  for item in client_results)
    actual = sum(float(item.get("actual_send_rate", 0.0) or 0.0)
                 for item in client_results)
    goodput = sum(float(item.get("goodput_qps", 0.0) or 0.0)
                  for item in client_results)
    client_cpu = sum(float(item.get("client_cpu_cores", 0.0) or 0.0)
                     for item in client_results)
    max_worker_cpu = max(
        [float(item.get("max_worker_cpu", 0.0) or 0.0)
         for item in client_results] or [0.0])
    errors = sum(int(item.get("errors", 0) or 0) for item in client_results)
    timeouts = sum(int(item.get("timeouts", 0) or 0)
                   for item in client_results)
    backpressure = sum(int(item.get("backpressure", 0) or 0)
                       for item in client_results)
    sent_total = sum(int(item.get("sent", 0) or 0) for item in client_results)
    max_send_queue = max(
        [int(item.get("send_queue_max", 0) or 0)
         for item in client_results] or [0])
    max_client_lag = max(
        [int(item.get("client_lag_max_us", 0) or 0)
         for item in client_results] or [0])
    client_limited = any(bool(item.get("client_limited", False))
                         for item in client_results)
    cpu_saturated = any(bool(item.get("cpu_saturated", False))
                        for item in client_results)
    returncode = 0 if all(code == 0 for code in client_returncodes) else 1
    if returncode == 0 and errors:
        returncode = 1

    server_stats = read_last_jsonl(case_dir / "server_stats.jsonl")
    # The client histogram cannot be merged exactly from JSON.  The P99
    # field here is completed-weighted; the maximum process P99 is kept
    # separately and must be treated as an approximation.
    return {
        "config": config_name,
        "model": model,
        "payload": args.payload,
        "conns": args.conns,
        "depth": args.depth,
        "offered_rate": offered,
        "actual_send_rate": actual,
        "goodput_qps": goodput,
        "qps_ratio": (goodput / offered) if offered else 0.0,
        "planned_p99_us": p99_weighted,
        "planned_p99_max_us": p99_max,
        "actual_p99_us": max(
            [float(item.get("lat_actual_p99_us", 0.0) or 0.0)
             for item in client_results] or [0.0]),
        "client_cpu_cores": client_cpu,
        "client_cpu_util": (client_cpu / len(config["client_shards"])
                            if config["client_shards"] else 0.0),
        "max_worker_cpu": max_worker_cpu,
        "cpu_saturated": cpu_saturated,
        "client_limited": client_limited,
        "backpressure": backpressure,
        "backpressure_ratio": (backpressure / sent_total) if sent_total else 0.0,
        "send_queue_max": max_send_queue,
        "client_lag_max_us": max_client_lag,
        "errors": errors,
        "timeouts": timeouts,
        "returncode": returncode,
        "server_cpu_pct": server_stats.get("process_cpu_pct", ""),
        "server_rss_mb": server_stats.get("rss_mb", ""),
        "processes": len(config["client_shards"]),
        "stats_cpu": config["stats_cpu"],
        "notes": "",
    }
def run_case(config_name, config, model, rate, port, outdir, args):
    payload_label = {11: "11b", 16384: "16k", 65536: "64k"}.get(
        args.payload, f"{args.payload}b")
    label = f"{config_name}_{model}_{payload_label}_r{int(rate // 1000)}k"
    case_dir = outdir / config_name / model / label
    case_dir.mkdir(parents=True, exist_ok=True)
    server_cmd = make_server_cmd(config, model, port, case_dir)
    (case_dir / "cmd.txt").write_text("server: " + " ".join(server_cmd) + "\n")
    log(f"{label}: server " + " ".join(server_cmd))

    server_log = open(case_dir / "server.log", "w")
    server = subprocess.Popen(server_cmd, stdout=server_log,
                              stderr=subprocess.STDOUT)
    clients = []
    client_logs = []
    try:
        if not port_ready(port, timeout=8.0):
            raise RuntimeError("server did not open port")
        time.sleep(0.2)

        shards = config["client_shards"]
        conns_list = split_even(args.conns, len(shards))
        rates = split_rate(rate, len(shards))
        for index, shard in enumerate(shards):
            proc_dir = case_dir / f"p{index}"
            proc_dir.mkdir(parents=True, exist_ok=True)
            cmd = make_client_cmd(shard, port, case_dir, index,
                                  conns_list[index], rates[index], args)
            (case_dir / f"p{index}_cmd.txt").write_text(
                " ".join(cmd) + "\n")
            log(f"{label}: p{index} " + " ".join(cmd))
            log_file = open(case_dir / f"p{index}_stdout.log", "w")
            client_logs.append(log_file)
            clients.append(subprocess.Popen(
                cmd, stdout=log_file, stderr=subprocess.STDOUT))

        returncodes = []
        for index, proc in enumerate(clients):
            try:
                returncodes.append(proc.wait(
                    timeout=args.warmup + args.duration + 60))
            except subprocess.TimeoutExpired:
                log(f"{label}: p{index} timed out, killing")
                proc.kill()
                proc.wait(timeout=3)
                returncodes.append(124)

        # Stop the server before aggregating.  The measurement is over and
        # P10 is free; pinning the aggregator there keeps the stats phase
        # off the client and server data-plane cores.
        stop_process(server, f"{label} server")
        server_log.close()
        try:
            os.sched_setaffinity(0, {config["stats_cpu"]})
            log(f"{label}: aggregation pinned to cpu {config['stats_cpu']}")
        except OSError as exc:
            log(f"{label}: aggregation affinity failed: {exc}")

        client_results = [
            read_json(case_dir / f"p{index}" / "client_result.json")
            for index in range(len(shards))
        ]
        row = aggregate(config_name, config, model, case_dir, args,
                        client_results, returncodes)
        (case_dir / "aggregate.json").write_text(json.dumps({
            "row": row,
            "per_process": client_results,
            "returncodes": returncodes,
        }, indent=2))
        return row
    except Exception as exc:
        log(f"{label}: FAILED: {exc}")
        stop_process(server, f"{label} server")
        server_log.close()
        return {
            "config": config_name, "model": model,
            "payload": args.payload, "conns": args.conns,
            "depth": args.depth, "offered_rate": rate,
            "actual_send_rate": 0.0, "goodput_qps": 0.0,
            "qps_ratio": 0.0, "planned_p99_us": 0.0,
            "planned_p99_max_us": 0.0, "actual_p99_us": 0.0,
            "client_cpu_cores": 0.0, "client_cpu_util": 0.0,
            "max_worker_cpu": 0.0, "cpu_saturated": False,
            "client_limited": True, "backpressure": 0,
            "backpressure_ratio": 0.0, "send_queue_max": 0,
            "client_lag_max_us": 0,
            "errors": 0, "timeouts": 0, "returncode": 1,
            "server_cpu_pct": "", "server_rss_mb": "",
            "processes": len(config["client_shards"]),
            "stats_cpu": config["stats_cpu"], "notes": str(exc),
        }
    finally:
        for proc in clients:
            stop_process(proc, f"{label} client")
        for log_file in client_logs:
            log_file.close()
        stop_process(server, f"{label} server")
        if not server_log.closed:
            server_log.close()
def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--configs", default="4e_multi,5e_single",
                        help="comma-separated: 4e_multi,5e_single")
    parser.add_argument("--models", default="sync,async",
                        help="comma-separated: sync,async")
    parser.add_argument("--rates", default="600000,1000000,2000000,3000000",
                        help="offered QPS list")
    parser.add_argument("--payload", type=int, default=11)
    parser.add_argument("--conns", type=int, default=200)
    parser.add_argument("--depth", type=int, default=64)
    parser.add_argument("--warmup", type=int, default=10,
                        help="minimum 10 s enforced by the client")
    parser.add_argument("--duration", type=int, default=30,
                        help="minimum 30 s enforced by the client")
    parser.add_argument("--port", type=int, default=18000)
    parser.add_argument("--out", default="",
                        help="output root; default experiments/.../data/<ts>")
    return parser.parse_args()


def main():
    args = parse_args()
    configs = parse_csv_list(args.configs)
    models = parse_csv_list(args.models)
    rates = parse_csv_list(args.rates, int)
    for name in configs:
        if name not in CONFIGS:
            log(f"unknown config {name}; choose from {list(CONFIGS)}")
            return 2
    for model in models:
        if model not in ("sync", "async"):
            log(f"unknown model {model}")
            return 2
    if not SERVER_BIN.is_file() or not CLIENT_BIN.is_file():
        log("missing rebenchmark binaries; build rebenchmark first")
        return 2

    root = Path(args.out) if args.out else (
        EXPERIMENT_DIR / "data" / datetime.now().strftime("%Y%m%d_%H%M%S"))
    root.mkdir(parents=True, exist_ok=True)
    log(f"output: {root}")
    log("frequency locking is external; run this under the locked sudo shell")

    env_doc = {"start": capture_env(), "end": None}
    (root / "env.json").write_text(json.dumps(env_doc, indent=2))
    log(
        "env start: governor={} no_turbo={} boost={}".format(
            env_doc["start"]["governor"] or "(missing)",
            env_doc["start"]["no_turbo"] or "(missing)",
            env_doc["start"]["boost"] or "(missing)",
        )
    )

    rows = []
    port = args.port
    for config_name in configs:
        config = CONFIGS[config_name]
        log(f"config={config_name}: {config['description']}")
        for model in models:
            for rate in rates:
                row = run_case(config_name, config, model, rate, port,
                               root, args)
                rows.append(row)
                with open(root / "results.csv", "w", newline="") as handle:
                    writer = csv.DictWriter(
                        handle, fieldnames=RESULT_FIELDS, extrasaction="ignore")
                    writer.writeheader()
                    writer.writerows(rows)
                log(
                    f"{row['config']}/{row['model']}/"
                    f"r{int(rate // 1000)}k: "
                    f"goodput={row['goodput_qps']:.0f} "
                    f"ratio={row['qps_ratio']:.3f} "
                    f"cpu={row['client_cpu_cores']:.3f} "
                    f"max_worker={row['max_worker_cpu']:.3f} "
                    f"limited={row['client_limited']} "
                    f"errors={row['errors']} timeouts={row['timeouts']}"
                )
                port += 1

    env_doc["end"] = capture_env()
    (root / "env.json").write_text(json.dumps(env_doc, indent=2))
    summary = {
        "args": vars(args),
        "rows": len(rows),
        "failed": sum(1 for row in rows if row.get("returncode", 1) != 0),
        "env": env_doc,
        "results": rows,
    }
    (root / "summary.json").write_text(json.dumps(summary, indent=2))
    log(f"done: {len(rows)} cases, failed={summary['failed']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())