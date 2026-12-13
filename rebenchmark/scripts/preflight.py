#!/usr/bin/env python3
"""Preflight and CPU power/frequency locking for rebenchmark.

Linux-only. Saves the original governor/turbo/boost state, locks the CPU into a
stable performance configuration, and restores the state on exit.
"""

import argparse
import atexit
import glob
import json
import os
import platform
import resource
import shutil
import signal
import sys
import time
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
REBENCH_DIR = SCRIPT_DIR.parent
PROJECT_DIR = REBENCH_DIR.parent
SERVER_BIN = REBENCH_DIR / "build" / "rx_bench_server"
CLIENT_BIN = REBENCH_DIR / "build" / "rx_bench_client"
FRAMEWORK_LIB = PROJECT_DIR / "build" / "libReactorX.a"
STATE_FILE = Path("/tmp/reactorx_cpu_state.json")

_restore_enabled = True
_original_state = {}


def log(msg):
    print(f"[preflight] {msg}", flush=True)


def read_text(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return None


def write_text(path, value):
    try:
        Path(path).write_text(str(value))
        return True
    except OSError as exc:
        log(f"cannot write {path}: {exc}")
        return False


def collect_cpu_state():
    state = {
        "governors": {},
        "no_turbo": read_text("/sys/devices/system/cpu/intel_pstate/no_turbo"),
        "boost": read_text("/sys/devices/system/cpu/cpufreq/boost"),
        "scaling_min_freq": {},
        "scaling_max_freq": {},
    }
    for path in sorted(glob.glob("/sys/devices/system/cpu/cpu*/cpufreq/scaling_governor")):
        state["governors"][path] = read_text(path)
    for path in sorted(glob.glob("/sys/devices/system/cpu/cpu*/cpufreq/scaling_min_freq")):
        state["scaling_min_freq"][path] = read_text(path)
    for path in sorted(glob.glob("/sys/devices/system/cpu/cpu*/cpufreq/scaling_max_freq")):
        state["scaling_max_freq"][path] = read_text(path)
    return state


def apply_lock():
    state = collect_cpu_state()
    if not any(state["governors"]):
        log("cpufreq sysfs not available; cannot lock frequency (test is invalid)")
        return None

    for path in state["governors"]:
        write_text(path, "performance")

    # 锁最高频：保持 turbo/boost 开启，而不是关闭它们。
    if state["no_turbo"] is not None:
        write_text("/sys/devices/system/cpu/intel_pstate/no_turbo", "0")
    if state["boost"] is not None:
        write_text("/sys/devices/system/cpu/cpufreq/boost", "1")

    # 测试必须锁频：scaling_min_freq = scaling_max_freq。
    for path, max_text in state["scaling_max_freq"].items():
        if max_text:
            write_text(path, max_text)
            min_path = path.replace("scaling_max_freq", "scaling_min_freq")
            write_text(min_path, max_text)

    return state


def restore_state():
    if not _restore_enabled or not _original_state:
        return
    state = _original_state
    for path, value in state.get("governors", {}).items():
        if value is not None:
            write_text(path, value)
    for key, path in (("no_turbo", "/sys/devices/system/cpu/intel_pstate/no_turbo"),
                      ("boost", "/sys/devices/system/cpu/cpufreq/boost")):
        value = state.get(key)
        if value is not None:
            write_text(path, value)
    for path, value in state.get("scaling_min_freq", {}).items():
        if value is not None:
            write_text(path, value)
    for path, value in state.get("scaling_max_freq", {}).items():
        if value is not None:
            write_text(path, value)
    log("CPU power/frequency state restored")


def signal_handler(signum, _frame):
    restore_state()
def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--no-restore", action="store_true",
                        help="leave the locked CPU state in place")
    parser.add_argument("--hold", action="store_true",
                        help="hold the CPU lock until SIGINT/SIGTERM, then restore")
    parser.add_argument("--out", default="", help="optional env.json output path")
    return parser.parse_args()


def main():
    global _restore_enabled, _original_state
    args = parse_args()
    _restore_enabled = not args.no_restore
    atexit.register(restore_state)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, signal_handler)

    log(f"host={platform.node()} kernel={platform.release()}")
    log(f"python={sys.version.split()[0]}")
    log(f"allowed_cpus={sorted(os.sched_getaffinity(0))}")

    for name in ("taskset", "perf"):
        path = shutil.which(name)
        log(f"{name}={path or 'MISSING'}")

    if not SERVER_BIN.is_file():
        log(f"missing server binary: {SERVER_BIN}")
        return 1
    if not CLIENT_BIN.is_file():
        log(f"missing client binary: {CLIENT_BIN}")
        return 1
    if not FRAMEWORK_LIB.is_file():
        log(f"missing framework library: {FRAMEWORK_LIB}")
        return 1

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    log(f"nofile soft={soft} hard={hard}")
    try:
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
        log(f"nofile raised to {hard}")
    except Exception as exc:
        log(f"cannot raise nofile: {exc}")

    paranoid = read_text("/proc/sys/kernel/perf_event_paranoid")
    log(f"perf_event_paranoid={paranoid}")

    if os.geteuid() != 0:
        log("root is required to lock CPU frequency; rerun with sudo")
        return 1

    _original_state = apply_lock()
    if _original_state is None:
        return 1

    STATE_FILE.write_text(json.dumps(_original_state, indent=2))
    log(f"saved CPU state to {STATE_FILE}")
    log(f"governor={read_text('/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor')}")
    log(f"no_turbo={read_text('/sys/devices/system/cpu/intel_pstate/no_turbo')}")
    log(f"boost={read_text('/sys/devices/system/cpu/cpufreq/boost')}")
    log(f"scaling_max_freq={read_text('/sys/devices/system/cpu/cpu0/cpufreq/scaling_max_freq')}")
    log(f"cpuinfo_max_freq={read_text('/sys/devices/system/cpu/cpu0/cpufreq/cpuinfo_max_freq')}")

    env = {
        "time": time.strftime("%Y-%m-%d %H:%M:%S"),
        "host": platform.node(),
        "kernel": platform.release(),
        "allowed_cpus": sorted(os.sched_getaffinity(0)),
        "governor": read_text("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        "no_turbo": read_text("/sys/devices/system/cpu/intel_pstate/no_turbo"),
        "boost": read_text("/sys/devices/system/cpu/cpufreq/boost"),
        "scaling_cur_freq": read_text("/sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq"),
        "scaling_max_freq": read_text("/sys/devices/system/cpu/cpu0/cpufreq/scaling_max_freq"),
        "cpuinfo_max_freq": read_text("/sys/devices/system/cpu/cpu0/cpufreq/cpuinfo_max_freq"),
        "perf_event_paranoid": paranoid,
        "server_bin": str(SERVER_BIN),
        "client_bin": str(CLIENT_BIN),
        "framework_lib": str(FRAMEWORK_LIB),
    }
    if args.out:
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(env, indent=2))
        log(f"env written to {out}")

    if args.hold:
        log("holding CPU lock; send SIGINT/SIGTERM to restore and exit")
        while True:
            time.sleep(1)

    log("preflight OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
    sys.exit(128 + signum)