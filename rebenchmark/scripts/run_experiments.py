#!/usr/bin/env python3
"""Run the throughput/latency and connection-scaling experiments in order.

One timestamped campaign directory contains two independent result trees:

    <campaign>/throughput_latency/
    <campaign>/connscale/

The two child runners remain standalone and must be run sequentially.  This
wrapper does not lock CPU itself; each child starts and stops its own CpuLock.
"""

import argparse
import json
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import bench_common as bc

SCRIPT_DIR = Path(__file__).resolve().parent
DATA_DIR = bc.REBENCH_DIR / "data"


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--out", default="",
                   help="exact campaign directory; default data/<timestamp>")
    p.add_argument("--formal-port", type=int, default=17600)
    p.add_argument("--conn-port", type=int, default=17800)
    p.add_argument("--warmup", type=int, default=10)
    p.add_argument("--duration", type=int, default=30)
    p.add_argument("--reps", type=int, default=1,
                   help="throughput/latency reps for A1/B1/B2")
    p.add_argument("--a2-reps", type=int, default=1)
    p.add_argument("--a3-reps", type=int, default=1)
    p.add_argument("--formal-phases", default="A1,A2,A3,B1,B2")
    p.add_argument("--conn-reps", type=int, default=3)
    p.add_argument("--conn-rates",
                   default="50000,100000,150000,200000")
    p.add_argument("--conn-conns", default="50,100,500,1000,2000")
    p.add_argument("--conn-depth", type=int, default=32)
    p.add_argument("--rss-limit-mb", type=int, default=4096)
    p.add_argument("--skip-formal", action="store_true")
    p.add_argument("--skip-connscale", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--resume", action="store_true")
    p.add_argument("--continue-on-failure", action="store_true")
    return p.parse_args()


def write_campaign(path, campaign):
    path.write_text(json.dumps(campaign, indent=2))


def build_formal_cmd(args, outdir):
    cmd = [
        sys.executable, str(SCRIPT_DIR / "run_phase1.py"),
        "--out", str(outdir),
        "--port", str(args.formal_port),
        "--warmup", str(args.warmup),
        "--duration", str(args.duration),
        "--reps", str(args.reps),
        "--a2-reps", str(args.a2_reps),
        "--a3-reps", str(args.a3_reps),
        "--phases", args.formal_phases,
        "--rss-limit-mb", str(args.rss_limit_mb),
    ]
    if args.dry_run:
        cmd.append("--dry-run")
    if args.resume:
        cmd.append("--resume")
    return cmd


def build_conn_cmd(args, outdir):
    cmd = [
        sys.executable, str(SCRIPT_DIR / "run_connscale.py"),
        "--out", str(outdir),
        "--port", str(args.conn_port),
        "--warmup", str(args.warmup),
        "--duration", str(args.duration),
        "--reps", str(args.conn_reps),
        "--rates", args.conn_rates,
        "--conns", args.conn_conns,
        "--depth", str(args.conn_depth),
        "--rss-limit-mb", str(args.rss_limit_mb),
    ]
    if args.dry_run:
        cmd.append("--dry-run")
    if args.resume:
        cmd.append("--resume")
    return cmd


def run_child(name, cmd, campaign_path, campaign):
    entry = {
        "name": name,
        "cmd": cmd,
        "started_at": datetime.now().isoformat(timespec="seconds"),
        "returncode": None,
    }
    campaign["children"].append(entry)
    write_campaign(campaign_path, campaign)
    bc.log("run " + " ".join(cmd))
    completed = subprocess.run(cmd)
    entry["returncode"] = completed.returncode
    entry["finished_at"] = datetime.now().isoformat(timespec="seconds")
    write_campaign(campaign_path, campaign)
    return completed.returncode


def main():
    args = parse_args()
    if args.skip_formal and args.skip_connscale:
        raise SystemExit("both experiments are skipped")
    if args.dry_run and args.resume:
        raise SystemExit("--dry-run and --resume are mutually exclusive")

    if args.out:
        root = Path(args.out)
    else:
        root = DATA_DIR / datetime.now().strftime("%Y%m%d_%H%M%S")
    root.mkdir(parents=True, exist_ok=True)

    campaign_path = root / "campaign.json"
    campaign = {
        "started_at": datetime.now().isoformat(timespec="seconds"),
        "root": str(root),
        "args": vars(args),
        "children": [],
    }
    write_campaign(campaign_path, campaign)
    bc.log(f"campaign: {root}")

    children = []
    if not args.skip_formal:
        children.append(("throughput_latency",
                         build_formal_cmd(args, root / "throughput_latency")))
    if not args.skip_connscale:
        children.append(("connscale",
                         build_conn_cmd(args, root / "connscale")))

    rc = 0
    for name, cmd in children:
        child_rc = run_child(name, cmd, campaign_path, campaign)
        if child_rc != 0:
            rc = child_rc
            if not args.continue_on_failure:
                break

    campaign["finished_at"] = datetime.now().isoformat(timespec="seconds")
    campaign["returncode"] = rc
    write_campaign(campaign_path, campaign)
    bc.log(f"campaign output: {root}")
    return rc


if __name__ == "__main__":
    sys.exit(main())