#!/usr/bin/env python3
"""Run raw/frame correctness checks for sync/async servers."""

import argparse
import json
import signal
import subprocess
import sys
import time
from pathlib import Path

import bench_common as bc
import verify


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="", help="base output directory")
    p.add_argument("--port", type=int, default=17200)
    p.add_argument("--server-cpus", default=bc.SERVER_CPUS)
    return p.parse_args()


def main():
    args = parse_args()
    bc.raise_nofile()
    outdir = bc.timestamp_dir("correctness", args.base or None)

    cases = []
    port = args.port
    try:
        with bc.CpuLock(outdir):
            for model in ("sync", "async"):
                for payload in (11, 16384, 65536):
                    for protocol in ("raw", "frame"):
                        name = f"{model}_{protocol}_{payload}"
                        case_dir = outdir / name
                        case_dir.mkdir(parents=True, exist_ok=True)
                        server_cmd = [
                            "taskset", "-c", args.server_cpus, str(bc.SERVER_BIN),
                            "--port", str(port), "--sub", "4",
                            "--model", model, "--workers", "4",
                            "--main-cpu", bc.SERVER_MAIN_CPU,
                            "--sub-cpus", bc.SERVER_SUB_CPUS,
                            "--protocol", protocol,
                            "--stats-file", str(case_dir / "server_stats.jsonl"),
                        ]
                        if model == "async":
                            server_cmd += ["--worker-cpus", bc.SERVER_WORKER_CPUS]
                        if protocol == "frame":
                            server_cmd += ["--frame-size", str(payload)]

                        (case_dir / "cmd.txt").write_text(" ".join(server_cmd) + "\n")
                        bc.log(f"case {name}")
                        server_log = open(case_dir / "server.log", "w")
                        server = subprocess.Popen(server_cmd, stdout=server_log,
                                                  stderr=subprocess.STDOUT)
                        time.sleep(1.0)
                        ok = False
                        error = ""
                        try:
                            if server.poll() is not None:
                                raise RuntimeError("server exited early")
                            if protocol == "raw":
                                verify.raw_checks(port, payload)
                            else:
                                verify.frame_checks(port, payload)
                            ok = True
                        except Exception as exc:
                            error = str(exc)
                            bc.log(f"FAIL {name}: {exc}")
                        finally:
                            server.send_signal(signal.SIGTERM)
                            try:
                                server.wait(timeout=5)
                            except subprocess.TimeoutExpired:
                                server.kill()
                            server_log.close()
                        cases.append({"name": name, "ok": ok, "error": error})
                        port += 1
    except Exception as exc:
        bc.log(f"correctness aborted: {exc}")
        return 1

    (outdir / "result.json").write_text(json.dumps(cases, indent=2))
    failed = [case for case in cases if not case["ok"]]
    bc.log(f"output: {outdir}")
    if failed:
        bc.log(f"failed cases: {len(failed)}")
        return 1
    bc.log(f"all {len(cases)} cases passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())