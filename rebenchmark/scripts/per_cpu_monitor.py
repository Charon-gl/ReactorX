#!/usr/bin/env python3
"""Per-logical-CPU and per-thread CPU sampler for the server-boundary proof.

The sampler only reads /proc; it does not modify ReactorX or the benchmark
binaries.  It is importable by run_server_boundary.py and can also be used
standalone while a benchmark is running.
"""

import argparse
import json
import os
import signal
import threading
import time
from pathlib import Path

CLOCK_TICKS = os.sysconf("SC_CLK_TCK")

# The server threads are pinned by taskset / CpuAffinity.  Parsing
# Cpus_allowed_list is more reliable than thread names, which all default to
# the executable name.
ROLE_BY_CPUS = {
    (0,): "main",
    (2,): "sub_p2",
    (4,): "sub_p4",
    (6,): "sub_p6",
    (8,): "sub_p8",
    (11,): "worker_p11",
    (12,): "cpu12",
    (13,): "worker_e13",
    (14,): "worker_e14",
    (15,): "worker_e15",
    (16,): "cpu16",
    (17,): "cpu17",
    (18,): "cpu18",
    (19,): "cpu19",
}


def parse_cpu_list(text):
    """Parse a Linux CPU list such as '0', '2,4,6,8' or '0-3'."""
    cpus = []
    for part in str(text).split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            left, right = part.split("-", 1)
            start, end = int(left), int(right)
            cpus.extend(range(start, end + 1))
        else:
            cpus.append(int(part))
    return tuple(sorted(set(cpus)))


def role_for_cpus(allowed):
    return ROLE_BY_CPUS.get(tuple(allowed), "other")


def stat_cpu_ticks(pid):
    """Return (utime, stime) for /proc/<pid>/stat."""
    text = Path(f"/proc/{pid}/stat").read_text()
    close = text.rfind(")")
    fields = text[close + 2:].split()
    return int(fields[11]), int(fields[12])


def read_thread(pid, tid):
    text = Path(f"/proc/{pid}/task/{tid}/stat").read_text()
    close = text.rfind(")")
    name = text[text.find("(") + 1:close]
    fields = text[close + 2:].split()
    utime, stime = int(fields[11]), int(fields[12])

    allowed = ()
    status = Path(f"/proc/{pid}/task/{tid}/status")
    try:
        for line in status.read_text().splitlines():
            if line.startswith("Cpus_allowed_list:"):
                allowed = parse_cpu_list(line.split(":", 1)[1])
                break
    except OSError:
        pass

    return {
        "tid": int(tid),
        "comm": name,
        "cpus_allowed": list(allowed),
        "role": role_for_cpus(allowed),
        "utime_ticks": utime,
        "stime_ticks": stime,
    }


def read_threads(pid):
    threads = []
    try:
        entries = Path(f"/proc/{pid}/task").iterdir()
    except OSError:
        return threads
    for entry in entries:
        if not entry.name.isdigit():
            continue
        try:
            threads.append(read_thread(pid, int(entry.name)))
        except (OSError, IndexError, ValueError):
            continue
    return threads


def read_process_cpu(pid):
    try:
        return stat_cpu_ticks(pid)
    except (OSError, IndexError, ValueError):
        return None


def read_rss_mb(pid):
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024.0
    except (OSError, ValueError):
        pass
    return 0.0


def read_cpu_ticks():
    """Return {cpu: fields} from the first /proc/stat block."""
    cpus = {}
    try:
        lines = Path("/proc/stat").read_text().splitlines()
    except OSError:
        return cpus
    for line in lines:
        if not line.startswith("cpu"):
            continue
        parts = line.split()
        name = parts[0]
        if name == "cpu":
            continue
        try:
            cpu = int(name[3:])
            values = [int(value) for value in parts[1:]]
        except ValueError:
            continue
        if len(values) >= 4:
            cpus[cpu] = values
    return cpus


def cpu_percent(previous, current):
    """Compute busy/user/system percentages from two /proc/stat records."""
    if previous is None or current is None or len(current) < 4:
        return {"busy_pct": 0.0, "user_pct": 0.0, "system_pct": 0.0}
    old_total = sum(previous[:8])
    new_total = sum(current[:8])
    total_delta = new_total - old_total
    if total_delta <= 0:
        return {"busy_pct": 0.0, "user_pct": 0.0, "system_pct": 0.0}

    old_idle = previous[3] + (previous[4] if len(previous) > 4 else 0)
    new_idle = current[3] + (current[4] if len(current) > 4 else 0)
    busy_delta = (new_total - new_idle) - (old_total - old_idle)

    old_user = previous[0] + (previous[1] if len(previous) > 1 else 0)
    new_user = current[0] + (current[1] if len(current) > 1 else 0)
    old_system = previous[2] + sum(previous[5:8])
    new_system = current[2] + sum(current[5:8])

    return {
        "busy_pct": 100.0 * busy_delta / total_delta,
        "user_pct": 100.0 * (new_user - old_user) / total_delta,
        "system_pct": 100.0 * (new_system - old_system) / total_delta,
    }


class CpuMonitor:
    """Background sampler for per-CPU and per-thread CPU percentages."""

    def __init__(self, server_pid, outdir, client_pid=None, interval=1.0,
                 monitor_cpu=10):
        self.server_pid = int(server_pid)
        self.client_pid = int(client_pid) if client_pid else None
        self.outdir = Path(outdir)
        self.outdir.mkdir(parents=True, exist_ok=True)
        self.interval = max(0.2, float(interval))
        self.monitor_cpu = int(monitor_cpu)
        self.path = self.outdir / "cpu_samples.jsonl"
        self._stop = threading.Event()
        self._thread = None
        self._prev_cpu = {}
        self._prev_threads = {self.server_pid: {}}
        self._prev_process = {self.server_pid: None}
        if self.client_pid:
            self._prev_threads[self.client_pid] = {}
            self._prev_process[self.client_pid] = None
        self._prev_ts = None
        self._out = None

    def start(self):
        self._out = open(self.path, "w")
        self._thread = threading.Thread(
            target=self._run, name="cpu-monitor", daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=self.interval + 3.0)
            self._thread = None
        if self._out is not None:
            self._out.flush()
            self._out.close()
            self._out = None

    def _pin_monitor(self):
        if self.monitor_cpu < 0:
            return
        try:
            os.sched_setaffinity(0, {self.monitor_cpu})
        except OSError:
            pass

    def _sample_process(self, pid):
        if pid is None:
            return None
        threads = read_threads(pid)
        previous = self._prev_threads.get(pid, {})
        values = []
        for thread in threads:
            old = previous.get(thread["tid"])
            if old is None:
                thread["cpu_pct"] = 0.0
            else:
                old_total = old[0] + old[1]
                new_total = thread["utime_ticks"] + thread["stime_ticks"]
                delta = new_total - old_total
                thread["cpu_pct"] = max(
                    0.0, 100.0 * delta / CLOCK_TICKS / self._elapsed)
            values.append(thread)

        current = read_process_cpu(pid)
        old_process = self._prev_process.get(pid)
        process_pct = 0.0
        if old_process is not None and current is not None:
            old_total = old_process[0] + old_process[1]
            new_total = current[0] + current[1]
            process_pct = max(
                0.0, 100.0 * (new_total - old_total)
                / CLOCK_TICKS / self._elapsed)
        self._prev_process[pid] = current
        self._prev_threads[pid] = {
            thread["tid"]: (thread["utime_ticks"], thread["stime_ticks"])
            for thread in threads
        }
        return {
            "pid": pid,
            "process_cpu_pct": process_pct,
            "rss_mb": read_rss_mb(pid),
            "threads": values,
        }

    def _run(self):
        self._pin_monitor()
        try:
            while not self._stop.is_set():
                self._sample_once()
                self._stop.wait(self.interval)
        finally:
            if self._out is not None:
                self._out.flush()

    def _sample_once(self):
        now = time.monotonic_ns()
        self._elapsed = ((now - self._prev_ts) / 1e9
                         if self._prev_ts is not None else 1.0)
        self._elapsed = max(self._elapsed, 1e-6)

        raw_cpus = read_cpu_ticks()
        cpus = {}
        for cpu, ticks in raw_cpus.items():
            cpus[str(cpu)] = cpu_percent(self._prev_cpu.get(cpu), ticks)
        self._prev_cpu = raw_cpus

        sample = {
            "ts_ns": now,
            "interval_s": self._elapsed,
            "server": self._sample_process(self.server_pid),
            "client": self._sample_process(self.client_pid),
            "cpus": cpus,
        }
        self._prev_ts = now
        if self._out is not None:
            self._out.write(json.dumps(sample, separators=(",", ":")) + "\n")
            self._out.flush()


def parse_args():
    parser = argparse.ArgumentParser(
        description="Sample per-CPU and per-thread CPU from /proc")
    parser.add_argument("--server-pid", type=int, required=True)
    parser.add_argument("--client-pid", type=int, default=None)
    parser.add_argument("--out", required=True,
                        help="directory for cpu_samples.jsonl")
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--monitor-cpu", type=int, default=10,
                        help="pin sampler to this CPU; -1 disables")
    parser.add_argument("--duration", type=float, default=0.0,
                        help="0 means run until Ctrl-C")
    return parser.parse_args()


def main():
    args = parse_args()
    monitor = CpuMonitor(args.server_pid, args.out, args.client_pid,
                         args.interval, args.monitor_cpu)
    monitor.start()
    stop = threading.Event()

    def handle_signal(_signum, _frame):
        stop.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    try:
        if args.duration > 0:
            stop.wait(args.duration)
        else:
            while not stop.is_set():
                stop.wait(1.0)
    finally:
        monitor.stop()
    print(f"cpu samples: {monitor.path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())