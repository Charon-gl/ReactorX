#!/usr/bin/env python3
"""Run one rebenchmark smoke case: start server, run client, save outputs."""

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

import bench_common as bc

SCRIPT_DIR = Path(__file__).resolve().parent
REBENCH_DIR = SCRIPT_DIR.parent
SERVER_BIN = REBENCH_DIR / "build" / "rx_bench_server"
CLIENT_BIN = REBENCH_DIR / "build" / "rx_bench_client"
PREFLIGHT = SCRIPT_DIR / "preflight.py"
SERVER_CPUS = bc.SERVER_CPUS
CLIENT_CPUS = bc.CLIENT_CPUS


def log(msg):
    print(f"[smoke] {msg}", flush=True)


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=17000)
    p.add_argument("--model", choices=("sync", "async"), default="sync")
    p.add_argument("--protocol", choices=("raw", "frame"), default="raw")
    p.add_argument("--mode", choices=("pingpong", "raw-open", "frame-single", "frame-pipeline"),
                   default="pingpong")
    p.add_argument("--payload", type=int, default=11)
    p.add_argument("--conns", type=int, default=100)
    p.add_argument("--workers", type=int, default=5)
    p.add_argument("--rate", type=float, default=0.0)
    p.add_argument("--depth", type=int, default=1)
    p.add_argument("--warmup", type=int, default=10)
    p.add_argument("--duration", type=int, default=30)
    p.add_argument("--timeout", type=int, default=5)
    p.add_argument("--sink", action="store_true")
    p.add_argument("--out", default="", help="base output directory")
    p.add_argument("--server-cpus", default=SERVER_CPUS)
    p.add_argument("--client-cpus", default=CLIENT_CPUS)
    p.add_argument("--main-cpu", type=int, default=bc.CLIENT_MAIN_CPU)
    return p.parse_args()


def port_available(port):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        try:
            s.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def raise_nofile():
    import resource
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
        return soft, hard, hard
    except Exception:
        return None


def main():
    args = parse_args()
    if not SERVER_BIN.is_file() or not CLIENT_BIN.is_file():
        log("missing binaries; build rebenchmark first")
        return 1
    if not port_available(args.port):
        log(f"port {args.port} is in use")
        return 1

    nofile = raise_nofile()
    if nofile:
        log(f"nofile {nofile[0]} -> {nofile[2]}")

    base = Path(args.out) if args.out else REBENCH_DIR / "data"
    outdir = base / datetime.now().strftime("%Y%m%d_%H%M%S") / "smoke"
    outdir.mkdir(parents=True, exist_ok=True)

    lock_cmd = [sys.executable, str(PREFLIGHT), "--hold",
                "--out", str(outdir / "env.json")]
    log("locking CPU frequency: " + " ".join(lock_cmd))
    lock_proc = subprocess.Popen(lock_cmd)
    time.sleep(0.8)
    if lock_proc.poll() is not None:
        log("CPU lock failed; run this script with sudo")
        return 1

    def stop_lock():
        if lock_proc is None:
            return
        if lock_proc.poll() is None:
            lock_proc.send_signal(signal.SIGTERM)
            try:
                lock_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                lock_proc.kill()

    server_cmd = [
        "taskset", "-c", args.server_cpus,
        str(SERVER_BIN), "--port", str(args.port), "--sub", "4",
        "--model", args.model, "--workers", "4", "--protocol", args.protocol,
        "--main-cpu", bc.SERVER_MAIN_CPU,
        "--sub-cpus", bc.SERVER_SUB_CPUS,
        "--stats-file", str(outdir / "server_stats.jsonl"),
    ]
    if args.model == "async":
        server_cmd += ["--worker-cpus", bc.SERVER_WORKER_CPUS]
    if args.protocol == "frame":
        server_cmd += ["--frame-size", str(args.payload)]
    if args.sink:
        server_cmd.append("--sink")

    client_cmd = [
        "taskset", "-c", args.client_cpus,
        str(CLIENT_BIN), "--host", "127.0.0.1", "--port", str(args.port),
        "--mode", args.mode, "--conns", str(args.conns),
        "--workers", str(args.workers), "--payload", str(args.payload),
        "--depth", str(args.depth), "--warmup", str(args.warmup),
        "--duration", str(args.duration), "--timeout", str(args.timeout),
        "--client-cpus", args.client_cpus,
        "--main-cpu", str(args.main_cpu),
        "--out", str(outdir / "client"),
    ]
    if args.rate > 0:
        client_cmd += ["--rate", str(args.rate)]
    if args.sink:
        client_cmd.append("--sink")

    log("server: " + " ".join(server_cmd))
    log("client: " + " ".join(client_cmd))

    server_log = open(outdir / "server.log", "w")
    server = subprocess.Popen(server_cmd, stdout=server_log, stderr=subprocess.STDOUT)
    time.sleep(1.5)
    if server.poll() is not None:
        log(f"server exited early: {server.returncode}")
        server_log.close()
        stop_lock()
        return 1

    rc = 1
    try:
        client = subprocess.run(client_cmd, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True)
        (outdir / "client_stdout.log").write_text(client.stdout)
        print(client.stdout)
        rc = client.returncode
    finally:
        server.send_signal(signal.SIGTERM)
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
        server_log.close()
        stop_lock()

    result_path = outdir / "client" / "client_result.json"
    result = {}
    if result_path.is_file():
        try:
            result = json.loads(result_path.read_text())
        except json.JSONDecodeError:
            pass

    run_info = {
        "server_cmd": server_cmd,
        "client_cmd": client_cmd,
        "client_returncode": rc,
        "result": result,
    }
    (outdir / "run.json").write_text(json.dumps(run_info, indent=2))
    log(f"output: {outdir}")
    return rc


if __name__ == "__main__":
    sys.exit(main())