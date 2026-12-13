#!/usr/bin/env python3
"""Collect paired server/client perf flame graphs for representative cases.

This script is intentionally outside the formal matrix.  It starts a 5E
server/client pair, waits through warmup, attaches ``perf record`` to both
processes for a steady-state window, then converts the samples through
FlameGraph's ``stackcollapse-perf.pl`` and ``flamegraph.pl``.

It must run as root: ``preflight.py`` locks CPU frequency and
``perf_event_paranoid=4`` blocks unprivileged sampling.  It does not change
the formal runner and does not collect upper-layer business cases.

Typical use:

    sudo python3 rebenchmark/scripts/collect_flamegraph.py --list-cases
    sudo python3 rebenchmark/scripts/collect_flamegraph.py --dry-run
    sudo python3 rebenchmark/scripts/collect_flamegraph.py \
        --out rebenchmark/analysis/flamegraph/20261213_night
"""

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

import bench_common as bc

REBENCH_DIR = bc.REBENCH_DIR
DEFAULT_FLAMEGRAPH_DIR = Path(
    os.environ.get("FLAMEGRAPH_DIR", "/home/charon/FlameGraph"))

SERVER_SYNC_CPUS = "0,2,4,6,8"
CLIENT_CPUS = bc.CLIENT_CPUS
CLIENT_MAIN_CPU = bc.CLIENT_MAIN_CPU

# Representative steady-state points.  These expose both server and client
# costs without spending the full formal-run budget.
DEFAULT_CASES = [
    {"name": "raw_11b_sync_2m", "protocol": "raw", "mode": "raw-open",
     "model": "sync", "payload": 11, "conns": 200, "depth": 64,
     "rate": 2000000},
    {"name": "raw_11b_async_2m", "protocol": "raw", "mode": "raw-open",
     "model": "async", "payload": 11, "conns": 200, "depth": 64,
     "rate": 2000000},
    {"name": "raw_16k_sync_250k", "protocol": "raw", "mode": "raw-open",
     "model": "sync", "payload": 16384, "conns": 200, "depth": 32,
     "rate": 250000},
    {"name": "raw_16k_async_250k", "protocol": "raw", "mode": "raw-open",
     "model": "async", "payload": 16384, "conns": 200, "depth": 32,
     "rate": 250000},
    {"name": "raw_64k_sync_70k", "protocol": "raw", "mode": "raw-open",
     "model": "sync", "payload": 65536, "conns": 200, "depth": 8,
     "rate": 70000},
    {"name": "raw_64k_async_70k", "protocol": "raw", "mode": "raw-open",
     "model": "async", "payload": 65536, "conns": 200, "depth": 8,
     "rate": 70000},
    {"name": "frame_64k_sync_d4_50k", "protocol": "frame",
     "mode": "frame-pipeline", "model": "sync", "payload": 65536,
     "conns": 50, "depth": 4, "rate": 50000},
    {"name": "frame_64k_async_d4_60k", "protocol": "frame",
     "mode": "frame-pipeline", "model": "async", "payload": 65536,
     "conns": 50, "depth": 4, "rate": 60000},
]


def log(message):
    print(f"[flame] {message}", flush=True)


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="",
                        help="output root; default analysis/flamegraph/<timestamp>")
    parser.add_argument("--flamegraph-dir", default=str(DEFAULT_FLAMEGRAPH_DIR),
                        help="directory containing stackcollapse-perf.pl and flamegraph.pl")
    parser.add_argument("--cases", default="",
                        help="comma-separated case names; empty = all defaults")
    parser.add_argument("--list-cases", action="store_true")
    parser.add_argument("--dry-run", action="store_true",
                        help="print cases and settings; do not start anything")
    parser.add_argument("--port", type=int, default=19000)
    parser.add_argument("--warmup", type=int, default=10,
                        help="client warmup seconds (minimum enforced by client)")
    parser.add_argument("--duration", type=int, default=30,
                        help="client total measurement seconds")
    parser.add_argument("--sample-duration", type=int, default=20,
                        help="perf sampling window inside the measurement; clamped")
    parser.add_argument("--freq", type=int, default=199,
                        help="perf sampling frequency (Hz)")
    parser.add_argument("--call-graph", choices=("fp", "dwarf"), default="fp",
                        help="perf call graph mode; release build has frame pointers")
    parser.add_argument("--perf-server-cpu", type=int, default=10,
                        help="idle CPU for the server perf wrapper")
    parser.add_argument("--perf-client-cpu", type=int, default=10,
                        help="idle CPU for the client perf wrapper; P10 is the "
                             "only CPU idle in both sync and async runs")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--server-only", action="store_true")
    group.add_argument("--client-only", action="store_true")
    return parser.parse_args()


def selected_cases(args):
    by_name = {case["name"]: case for case in DEFAULT_CASES}
    if not args.cases:
        return list(DEFAULT_CASES)
    names = [name.strip() for name in args.cases.split(",") if name.strip()]
    unknown = [name for name in names if name not in by_name]
    if unknown:
        raise SystemExit(f"unknown case(s): {', '.join(unknown)}")
    return [by_name[name] for name in names]


def server_cpus(model):
    return bc.SERVER_CPUS if model == "async" else SERVER_SYNC_CPUS


def make_server_cmd(case, port, case_dir):
    cmd = [
        "taskset", "-c", server_cpus(case["model"]), str(bc.SERVER_BIN),
        "--port", str(port), "--sub", "4",
        "--model", case["model"], "--workers", "4",
        "--protocol", case["protocol"],
        "--main-cpu", bc.SERVER_MAIN_CPU,
        "--sub-cpus", bc.SERVER_SUB_CPUS,
        "--stats-file", str(case_dir / "server_stats.jsonl"),
    ]
    if case["model"] == "async":
        cmd += ["--worker-cpus", bc.SERVER_WORKER_CPUS]
    if case["protocol"] == "frame":
        cmd += ["--frame-size", str(case["payload"])]
    return cmd


def make_client_cmd(case, port, case_dir, args):
    return [
        "taskset", "-c", CLIENT_CPUS, str(bc.CLIENT_BIN),
        "--host", "127.0.0.1", "--port", str(port),
        "--mode", case["mode"], "--conns", str(case["conns"]),
        "--workers", "5", "--payload", str(case["payload"]),
        "--depth", str(case["depth"]), "--rate", str(case["rate"]),
        "--warmup", str(args.warmup), "--duration", str(args.duration),
        "--timeout", "5",
        "--client-cpus", CLIENT_CPUS, "--main-cpu", str(CLIENT_MAIN_CPU),
        "--out", str(case_dir / "client"),
    ]


def make_perf_cmd(pid, data_path, duration, args, cpu):
    return [
        "taskset", "-c", str(cpu), "perf", "record",
        "-o", str(data_path),
        "-F", str(args.freq),
        "-g", "--call-graph", args.call_graph,
        "-p", str(pid),
        "--", "sleep", str(duration),
    ]


def stop_process(proc, name, timeout=5.0):
    if proc is None or proc.poll() is not None:
        return
    log(f"stopping {name} pid={proc.pid}")
    proc.terminate()
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=2.0)


def wait_ready(proc, port, timeout=8.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            return False
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return True
        except OSError:
            time.sleep(0.05)
    return proc.poll() is None


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, json.JSONDecodeError):
        return {}


def convert_perf(perf_data, case_dir, label, flamegraph_dir, title):
    script_path = case_dir / f"{label}.perf.script"
    folded_path = case_dir / f"{label}.folded"
    svg_path = case_dir / f"{label}.svg"
    log_path = case_dir / f"{label}.convert.log"

    stackcollapse = flamegraph_dir / "stackcollapse-perf.pl"
    flamegraph = flamegraph_dir / "flamegraph.pl"
    if not stackcollapse.is_file() or not flamegraph.is_file():
        log(f"{label}: missing FlameGraph scripts in {flamegraph_dir}")
        return svg_path, False
    if not perf_data.is_file() or perf_data.stat().st_size == 0:
        log(f"{label}: missing/empty perf data")
        return svg_path, False

    with open(log_path, "w") as convert_log:
        with open(script_path, "w") as script_out:
            script = subprocess.run(
                ["perf", "script", "-i", str(perf_data)],
                stdout=script_out, stderr=convert_log,
                check=False, timeout=120)
        if script.returncode != 0:
            log(f"{label}: perf script failed rc={script.returncode}")
            return svg_path, False

        with open(folded_path, "w") as folded:
            collapse = subprocess.run(
                [str(stackcollapse), str(script_path)],
                stdout=folded, stderr=convert_log, check=False, timeout=120)
        if collapse.returncode != 0:
            log(f"{label}: stackcollapse failed rc={collapse.returncode}")
            return svg_path, False

        with open(svg_path, "w") as svg:
            flame = subprocess.run(
                [str(flamegraph), "--title", title, str(folded_path)],
                stdout=svg, stderr=convert_log, check=False, timeout=120)
        if flame.returncode != 0:
            log(f"{label}: flamegraph failed rc={flame.returncode}")
            return svg_path, False

    return svg_path, True


def run_case(case, case_dir, port, args, flamegraph_dir):
    case_dir.mkdir(parents=True, exist_ok=True)
    server_cmd = make_server_cmd(case, port, case_dir)
    client_cmd = make_client_cmd(case, port, case_dir, args)
    sample = max(5, min(args.sample_duration,
                        args.duration - args.warmup - 2))
    (case_dir / "cmd.txt").write_text(
        "server: " + " ".join(server_cmd) + "\n"
        "client: " + " ".join(client_cmd) + "\n"
        f"sample_duration: {sample}s\n"
    )
    log(f"{case['name']}: {case['model']} {case['protocol']} "
        f"{case['payload']}B rate={case['rate']}")
    log("  server: " + " ".join(server_cmd))
    log("  client: " + " ".join(client_cmd))

    server_log = open(case_dir / "server.log", "w")
    client_log = open(case_dir / "client_stdout.log", "w")
    server = subprocess.Popen(server_cmd, stdout=server_log,
                              stderr=subprocess.STDOUT)
    client = None
    perf_procs = []
    perf_logs = []
    client_rc = 1
    try:
        if not wait_ready(server, port):
            raise RuntimeError("server did not stay up")
        time.sleep(1.0)

        client = subprocess.Popen(client_cmd, stdout=client_log,
                                  stderr=subprocess.STDOUT)
        time.sleep(args.warmup + 1.0)
        if client.poll() is not None:
            raise RuntimeError(
                f"client exited during warmup rc={client.returncode}")

        perf_specs = []
        if not args.client_only:
            perf_specs.append(("server", server.pid,
                               args.perf_server_cpu,
                               case_dir / "server.perf.data"))
        if not args.server_only:
            perf_specs.append(("client", client.pid,
                               args.perf_client_cpu,
                               case_dir / "client.perf.data"))

        for label, pid, cpu, data_path in perf_specs:
            perf_log = open(case_dir / f"{label}.perf.log", "w")
            perf_logs.append(perf_log)
            cmd = make_perf_cmd(pid, data_path, sample, args, cpu)
            (case_dir / f"{label}.perf.cmd.txt").write_text(
                " ".join(cmd) + "\n")
            log("  perf " + " ".join(cmd))
            perf_procs.append(subprocess.Popen(
                cmd, stdout=perf_log, stderr=subprocess.STDOUT))

        try:
            client_rc = client.wait(
                timeout=args.warmup + args.duration + 60)
        except subprocess.TimeoutExpired:
            log("client timed out; killing")
            client.kill()
            client_rc = client.wait(timeout=3)
        for proc in perf_procs:
            try:
                proc.wait(timeout=sample + 30)
            except subprocess.TimeoutExpired:
                log("perf timed out; killing")
                proc.kill()
                proc.wait(timeout=3)
    finally:
        if client is not None:
            stop_process(client, "client")
        for proc in perf_procs:
            stop_process(proc, "perf")
        stop_process(server, "server")
        for handle in perf_logs + [server_log, client_log]:
            if not handle.closed:
                handle.close()

    result = read_json(case_dir / "client" / "client_result.json")
    svg = {}
    if not args.client_only:
        svg["server"], _ = convert_perf(
            case_dir / "server.perf.data", case_dir, "server",
            flamegraph_dir, f"{case['name']} server")
    if not args.server_only:
        svg["client"], _ = convert_perf(
            case_dir / "client.perf.data", case_dir, "client",
            flamegraph_dir, f"{case['name']} client")
    return {
        "name": case["name"],
        "model": case["model"],
        "protocol": case["protocol"],
        "payload": case["payload"],
        "rate": case["rate"],
        "returncode": client_rc,
        "qps_ratio": result.get("qps_ratio", ""),
        "client_cpu_cores": result.get("client_cpu_cores", ""),
        "max_worker_cpu": result.get("max_worker_cpu", ""),
        "client_limited": result.get("client_limited", ""),
        "errors": result.get("errors", ""),
        "timeouts": result.get("timeouts", ""),
        "server_svg": str(svg.get("server", "")),
        "client_svg": str(svg.get("client", "")),
    }


def main():
    args = parse_args()
    cases = selected_cases(args)
    if args.list_cases:
        for case in cases:
            print(f"{case['name']}: {case['model']} {case['protocol']} "
                  f"{case['payload']}B conns={case['conns']} "
                  f"depth={case['depth']} rate={case['rate']}")
        return 0

    out = Path(args.out) if args.out else (
        REBENCH_DIR / "analysis" / "flamegraph" /
        datetime.now().strftime("%Y%m%d_%H%M%S"))
    flamegraph_dir = Path(args.flamegraph_dir)
    sample = max(5, min(args.sample_duration,
                        args.duration - args.warmup - 2))

    if args.dry_run:
        print(json.dumps({
            "out": str(out),
            "flamegraph_dir": str(flamegraph_dir),
            "cases": [case["name"] for case in cases],
            "sample_duration": sample,
            "freq": args.freq,
            "call_graph": args.call_graph,
            "server_only": args.server_only,
            "client_only": args.client_only,
        }, indent=2))
        return 0

    if os.geteuid() != 0:
        log("ERROR: run as root (sudo); CPU lock and perf sampling are privileged")
        return 2
    for path in (bc.SERVER_BIN, bc.CLIENT_BIN):
        if not path.is_file():
            log(f"ERROR: missing binary {path}")
            return 2
    if not shutil.which("perf"):
        log("ERROR: perf not found")
        return 2
    for name in ("stackcollapse-perf.pl", "flamegraph.pl"):
        if not (flamegraph_dir / name).is_file():
            log(f"ERROR: missing {flamegraph_dir / name}")
            return 2

    out.mkdir(parents=True, exist_ok=True)
    log(f"output: {out}")
    log(f"flamegraph: {flamegraph_dir}")
    paranoid = Path("/proc/sys/kernel/perf_event_paranoid")
    log(f"perf_event_paranoid={paranoid.read_text().strip()}")
    log(f"sampling: {args.freq} Hz, {args.call_graph} call graph, {sample}s")

    rows = []
    port = args.port
    try:
        with bc.CpuLock(out):
            for case in cases:
                case_dir = out / case["name"]
                try:
                    row = run_case(case, case_dir, port, args, flamegraph_dir)
                except Exception as exc:
                    log(f"{case['name']}: FAILED: {exc}")
                    row = {
                        "name": case["name"], "model": case["model"],
                        "protocol": case["protocol"],
                        "payload": case["payload"], "rate": case["rate"],
                        "returncode": 1, "notes": str(exc),
                    }
                rows.append(row)
                (out / "summary.json").write_text(json.dumps(
                    {"args": vars(args), "rows": rows}, indent=2))
                log(f"{case['name']}: done rc={row['returncode']} "
                    f"ratio={row.get('qps_ratio', '')} "
                    f"server={row.get('server_svg', '')} "
                    f"client={row.get('client_svg', '')}")
                port += 1
    except Exception as exc:
        log(f"collection aborted: {exc}")
        (out / "summary.json").write_text(json.dumps(
            {"args": vars(args), "rows": rows, "error": str(exc)}, indent=2))
        return 1

    (out / "summary.json").write_text(json.dumps(
        {"args": vars(args), "rows": rows}, indent=2))
    log(f"done: {len(rows)} cases -> {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())