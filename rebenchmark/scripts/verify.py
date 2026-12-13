#!/usr/bin/env python3
"""Byte-level correctness checks for rebenchmark raw/frame servers."""

import argparse
import resource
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
PREFLIGHT = SCRIPT_DIR / "preflight.py"
SERVER_BIN = REBENCH_DIR / "build" / "rx_bench_server"
SERVER_CPUS = bc.SERVER_CPUS


def log(msg):
    print(f"[verify] {msg}", flush=True)


def recv_exact(sock, n):
    out = bytearray()
    while len(out) < n:
        chunk = sock.recv(n - len(out))
        if not chunk:
            raise RuntimeError(f"connection closed at {len(out)}/{n}")
        out.extend(chunk)
    return bytes(out)


def raw_checks(port, payload):
    pattern = bytes((i * 37 + 11) & 0xFF for i in range(payload))

    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.settimeout(5)
        sock.sendall(pattern)
        got = recv_exact(sock, payload)
        assert got == pattern, "raw whole-payload echo mismatch"

    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.settimeout(5)
        cut = max(1, payload // 3)
        sock.sendall(pattern[:cut])
        sock.sendall(pattern[cut:])
        got = recv_exact(sock, payload)
        assert got == pattern, "raw split-send echo mismatch"

    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.settimeout(5)
        sock.sendall(pattern)
        sock.sendall(pattern)
        got = recv_exact(sock, payload * 2)
        assert got == pattern + pattern, "raw two-send echo mismatch"


def frame_checks(port, frame_size):
    frames = [bytes(((i + j) * 17 + 3) & 0xFF for i in range(frame_size)) for j in range(3)]

    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.settimeout(5)
        sock.sendall(frames[0])
        got = recv_exact(sock, frame_size)
        assert got == frames[0], "frame single mismatch"

    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.settimeout(5)
        cut = max(1, frame_size // 2)
        sock.sendall(frames[0][:cut])
        time.sleep(0.05)
        sock.sendall(frames[0][cut:])
        got = recv_exact(sock, frame_size)
        assert got == frames[0], "frame half-packet mismatch"

    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.settimeout(5)
        sock.sendall(frames[0] + frames[1] + frames[2])
        got = recv_exact(sock, frame_size * 3)
        assert got == frames[0] + frames[1] + frames[2], "frame coalesced mismatch"


def main():
    try:
        _soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    except Exception:
        pass

    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=17110)
    parser.add_argument("--model", choices=("sync", "async"), default="sync")
    parser.add_argument("--payload", type=int, default=11)
    parser.add_argument("--server-cpus", default=SERVER_CPUS)
    args = parser.parse_args()

    if not SERVER_BIN.is_file():
        log(f"missing server binary: {SERVER_BIN}")
        return 1

    outdir = REBENCH_DIR / "data" / datetime.now().strftime("%Y%m%d_%H%M%S") / "verify"
    outdir.mkdir(parents=True, exist_ok=True)

    lock_proc = subprocess.Popen([
        sys.executable, str(PREFLIGHT), "--hold",
        "--out", str(outdir / "env.json"),
    ])
    time.sleep(0.8)
    if lock_proc.poll() is not None:
        log("CPU lock failed; run verify.py with sudo")
        return 1

    def stop_lock():
        if lock_proc.poll() is None:
            lock_proc.send_signal(signal.SIGTERM)
            try:
                lock_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                lock_proc.kill()

    def run_case(protocol):
        cmd = [
            "taskset", "-c", args.server_cpus, str(SERVER_BIN),
            "--port", str(args.port), "--sub", "4", "--model", args.model,
            "--workers", "4", "--main-cpu", bc.SERVER_MAIN_CPU,
            "--sub-cpus", bc.SERVER_SUB_CPUS, "--protocol", protocol,
        ]
        if args.model == "async":
            cmd += ["--worker-cpus", bc.SERVER_WORKER_CPUS]
        if protocol == "frame":
            cmd += ["--frame-size", str(args.payload)]

        server = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
        time.sleep(1.0)
        try:
            if server.poll() is not None:
                raise RuntimeError("server exited early")
            if protocol == "raw":
                raw_checks(args.port, args.payload)
            else:
                frame_checks(args.port, args.payload)
            log(f"{args.model}/{protocol} OK")
        finally:
            server.send_signal(signal.SIGTERM)
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()

    try:
        run_case("raw")
        run_case("frame")
    except Exception as exc:
        log(f"FAIL: {exc}")
        return 1
    finally:
        stop_lock()
    return 0


if __name__ == "__main__":
    sys.exit(main())