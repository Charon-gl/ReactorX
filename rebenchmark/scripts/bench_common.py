#!/usr/bin/env python3
"""Shared runner helpers for rebenchmark scripts."""

import json
import os
import resource
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
REBENCH_DIR = SCRIPT_DIR.parent
PROJECT_DIR = REBENCH_DIR.parent
SERVER_BIN = REBENCH_DIR / "build" / "rx_bench_server"
CLIENT_BIN = REBENCH_DIR / "build" / "rx_bench_client"
PREFLIGHT = SCRIPT_DIR / "preflight.py"

# i7-13650HX: 6 P-cores (0-11, SMT pairs 0/1 ... 10/11)
# and 8 E-cores (12-19, no SMT).
#
# Candidate A (5E single process); 4E multi-process candidate lives in
# rebenchmark/experiments/client_4e_multi/.
#   client data plane: E12,E16,E17,E18,E19
#   client main:       E12 (main sleeps during measurement; shares the
#                      non-SMT E core with worker 0, no hyperthread peer)
#   server sync:       P0,2,4,6,8 (main + four sub reactors)
#   server async:      P0,2,4,6,8 + P11 + E13,E14,E15
#                      (workers: 11,13,14,15)
# P10 is idle, so the async worker on P11 has no sibling contention.
SERVER_MAIN_CPU = "0"
SERVER_SUB_CPUS = "2,4,6,8"
SERVER_WORKER_CPUS = "11,13,14,15"
SERVER_CPUS = "0,2,4,6,8,11,13,14,15"
CLIENT_CPUS = "12,16,17,18,19"
CLIENT_MAIN_CPU = 12


def log(msg):
    print(f"[bench] {msg}", flush=True)


def raise_nofile():
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
        log(f"nofile {soft} -> {hard}")
    except Exception as exc:
        log(f"cannot raise nofile: {exc}")


def timestamp_dir(label, base=None):
    root = Path(base) if base else REBENCH_DIR / "data"
    outdir = root / datetime.now().strftime("%Y%m%d_%H%M%S") / label
    outdir.mkdir(parents=True, exist_ok=True)
    return outdir


class CpuLock:
    def __init__(self, outdir):
        self.outdir = Path(outdir)
        self.proc = None

    def __enter__(self):
        if not PREFLIGHT.is_file():
            raise RuntimeError(f"missing {PREFLIGHT}")
        cmd = [sys.executable, str(PREFLIGHT), "--hold",
               "--out", str(self.outdir / "env.json")]
        log("locking CPU frequency: " + " ".join(cmd))
        self.proc = subprocess.Popen(cmd)
        time.sleep(0.8)
        if self.proc.poll() is not None:
            raise RuntimeError("CPU lock failed; run with sudo")
        return self

    def __exit__(self, exc_type, exc, tb):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        return False


def run_case(name, outdir, server_args, client_args,
             server_cpus=SERVER_CPUS, client_cpus=CLIENT_CPUS,
             startup_wait=1.5):
    outdir = Path(outdir) / name
    outdir.mkdir(parents=True, exist_ok=True)

    server_cmd = ["taskset", "-c", server_cpus, str(SERVER_BIN)] + server_args
    client_cmd = ["taskset", "-c", client_cpus, str(CLIENT_BIN)] + client_args

    (outdir / "cmd.txt").write_text(
        "server: " + " ".join(server_cmd) + "\n"
        "client: " + " ".join(client_cmd) + "\n"
    )
    log("server: " + " ".join(server_cmd))
    log("client: " + " ".join(client_cmd))

    server_log = open(outdir / "server.log", "w")
    server = subprocess.Popen(server_cmd, stdout=server_log, stderr=subprocess.STDOUT)
    time.sleep(startup_wait)
    if server.poll() is not None:
        server_log.close()
        raise RuntimeError(f"server exited early: {server.returncode}")

    rc = 1
    client_output = ""
    try:
        client = subprocess.run(client_cmd, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True)
        client_output = client.stdout
        (outdir / "client_stdout.log").write_text(client_output)
        print(client_output, flush=True)
        rc = client.returncode
    finally:
        server.terminate()
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
        server_log.close()

    result = {}
    result_path = outdir / "client" / "client_result.json"
    if result_path.is_file():
        try:
            result = json.loads(result_path.read_text())
        except json.JSONDecodeError:
            pass

    (outdir / "run.json").write_text(json.dumps({
        "name": name,
        "server_cmd": server_cmd,
        "client_cmd": client_cmd,
        "client_returncode": rc,
        "result": result,
    }, indent=2))

    return {
        "name": name,
        "outdir": str(outdir),
        "returncode": rc,
        "result": result,
    }