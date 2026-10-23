"""The experiment driver (M9): runs a figure's workload against the router and writes one
schema-valid results/<run-id>/ per run. The run directory is the last line on stdout.

    python eval/driver.py --profile single --figure f1 --data /dataset --gt /dataset/gt-q1000 --runs 3 \\
        --reset-cmd 'make down clean-volumes up PROFILE=single'
    python eval/driver.py --profile single --figure f2 --data /dataset --preload 100000 \\
        --insert-rates 0,1000,5000 --probes 50

f1, f4 and f5 execute the runbook (f4/f5 differ only in what the cluster looks like while they
run); f2 runs retrievability probes. f3 is driven together with M10's fault backends.
Every run needs an empty cluster: with --runs > 1, --reset-cmd brings up a fresh one.
"""

from __future__ import annotations

import argparse
import logging
import os
import shlex
import subprocess
import sys
import time
from collections.abc import Callable

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from driverlib import manifest as mf  # noqa: E402
from driverlib.client import Offsets, Producer, Router, next_offsets  # noqa: E402
from driverlib.freshness import ProbePlan, run_freshness  # noqa: E402
from driverlib.runner import Target, gt_query_count, read_steps, run_runbook  # noqa: E402
from driverlib.writers import RunWriter, validate_run  # noqa: E402

log = logging.getLogger("driver")
RUNBOOK_FIGURES = ("f1", "f4", "f5", "smoke")


def parse(argv: list[str] | None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--profile", required=True, choices=["single", "lan", "cloud"])
    ap.add_argument("--figure", required=True, choices=[*RUNBOOK_FIGURES, "f2"])
    ap.add_argument("--data", required=True, help="dataset dir: base-clustered.fbin, query.fbin, runbook.jsonl")
    ap.add_argument("--gt", help="ground-truth dir (runbook figures)")
    ap.add_argument("--runbook", help="default: <data>/runbook.jsonl")
    ap.add_argument("--slice", type=int, help="run only the first N runbook steps")
    ap.add_argument("--runs", type=int, default=1)
    ap.add_argument("--out", default=os.path.join(mf.ROOT, "results"))
    ap.add_argument("--ns", default="default", help="namespace written and searched")
    ap.add_argument("--search-every", type=int, default=1, help="runtime lever: search every m-th search step")
    ap.add_argument("--no-barrier", action="store_true", help="search without waiting for writes to be applied")
    ap.add_argument("--min-coverage", type=float, default=0.0)
    ap.add_argument("--ef-search", type=int, default=0, help="0 = VS_INDEX_EF_SEARCH")
    ap.add_argument("--router", help="default: VS_ROUTER_ADDR")
    ap.add_argument("--shard-addr", help="poll AppliedOffset here instead of every VS_SHARD_ADDR_TEMPLATE replica")
    ap.add_argument("--producer", default="producer", help="cmd/producer binary")
    ap.add_argument("--rpc-timeout-s", type=float, default=10.0)
    ap.add_argument("--barrier-timeout-s", type=float, default=600.0)
    ap.add_argument("--reset-cmd", help="shell command that brings up an empty cluster before runs 2..N")
    ap.add_argument("--allow-nonempty", action="store_true", help="skip the empty-cluster check")
    ap.add_argument("--iperf3", action="store_true", help="L/C: also measure bandwidth to the router host")
    ap.add_argument("--notes", default="")
    f2 = ap.add_argument_group("f2 (retrievability probes)")
    f2.add_argument("--preload", type=int, default=0, help="vectors inserted before probing (graph size)")
    f2.add_argument("--insert-rates", default="0", help="background insert rates, vectors/s, comma-separated")
    f2.add_argument("--probes", type=int, default=50, help="probes per insert rate")
    f2.add_argument("--probe-timeout-s", type=float, default=30.0)
    f2.add_argument("--probe-gap-s", type=float, default=0.2)
    f2.add_argument("--poll-ms", type=float, default=1.0)
    args = ap.parse_args(argv)
    if args.figure in RUNBOOK_FIGURES and not args.gt:
        ap.error(f"--figure {args.figure} needs --gt")
    if args.runs > 1 and not args.reset_cmd:
        ap.error("--runs > 1 needs --reset-cmd: every run starts from an empty cluster")
    return args


def connect(args: argparse.Namespace, cfg: dict, run_idx: int) -> tuple[Target, object]:
    """The real system: router, replica offsets, and two producers (probes, background)."""
    if run_idx > 0:
        log.info("reset: %s", args.reset_cmd)
        subprocess.run(args.reset_cmd, shell=True, check=True)
    router = Router(args.router or cfg["VS_ROUTER_ADDR"], args.rpc_timeout_s)
    router.wait_ready(args.barrier_timeout_s)
    if args.shard_addr:
        offsets = Offsets({"override": args.shard_addr}, args.rpc_timeout_s)
    else:
        offsets = Offsets.from_template(cfg["VS_SHARD_ADDR_TEMPLATE"], int(cfg["VS_SHARD_COUNT"]),
                                        int(cfg["VS_REPLICATION_FACTOR"]), args.rpc_timeout_s)
    cmd = [args.producer, "--data", os.path.join(args.data, "base-clustered.fbin")]
    background = Producer(cmd) if args.figure == "f2" else None
    return Target(router, offsets, Producer(cmd), args.ns, args.ef_search, args.min_coverage,
                  args.barrier_timeout_s), background


def read_fbin(path: str) -> np.ndarray:
    n, d = np.fromfile(path, dtype="<u4", count=2)
    return np.memmap(path, dtype="<f4", mode="r", offset=8, shape=(int(n), int(d)))


def main(argv: list[str] | None = None,
         connect: Callable[[argparse.Namespace, dict, int], tuple[Target, object]] = connect) -> list[str]:
    args = parse(argv)
    cfg = mf.resolved_config()
    cfg["VS_PROFILE"] = args.profile
    rb_path = args.runbook or os.path.join(args.data, "runbook.jsonl")
    base = read_fbin(os.path.join(args.data, "base-clustered.fbin"))
    queries = None
    if args.figure in RUNBOOK_FIGURES:
        queries = np.asarray(read_fbin(os.path.join(args.data, "query.fbin"))[: gt_query_count(args.gt)])
    dirs = []
    for r in range(args.runs):
        target, background = connect(args, cfg, r)
        try:
            dirs.append(one_run(args, cfg, target, background, base, queries, rb_path, r))
        finally:
            for p in (target.producer, background):
                if p is not None:
                    p.close()
            target.router.close()
    for d in dirs:
        print(d)  # the run directory is the last stdout line (results-schema.md)
    return dirs


def one_run(args, cfg, t: Target, background, base, queries, rb_path: str, r: int) -> str:
    pmap = t.router.placement_map()
    if pmap.mode != cfg["VS_PLACEMENT_MODE"]:
        raise RuntimeError(f"router places by {pmap.mode!r}, VS_PLACEMENT_MODE says {cfg['VS_PLACEMENT_MODE']!r}")
    if not args.allow_nonempty and any(o for offs in t.offsets.poll().values() for o in offs.values()):
        raise RuntimeError("cluster is not empty: every run must start from a fresh log (use --reset-cmd)")

    sha, dirty = mf.git_state()
    rid = mf.run_id(args.figure, args.profile, sha, args.out)
    w = RunWriter(os.path.join(args.out, rid))
    handler = logging.FileHandler(os.path.join(w.dir, "driver.log"))
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    log.addHandler(handler)
    log.setLevel(logging.INFO)
    router_host = (args.router or cfg["VS_ROUTER_ADDR"]).rsplit(":", 1)[0]
    notes = [f"run {r + 1}/{args.runs}", f"barrier={'off' if args.no_barrier else 'on'}"]
    man = {
        "run_id": rid, "figure": args.figure, "profile": args.profile, "system": "system",
        "started_utc": mf.utc_now(), "git_sha": sha, "git_dirty": dirty,
        "dataset": {"name": "sift", "slice_size": int(len(base)), "dim": int(base.shape[1]),
                    "metric": cfg["VS_INDEX_METRIC"]},
        "runbook": mf.runbook_info(rb_path), "config": cfg,
        "topology": {"shards": int(cfg["VS_SHARD_COUNT"]), "replication_factor": int(cfg["VS_REPLICATION_FACTOR"]),
                     "partitions": int(cfg["VS_PARTITIONS"]), "placement_mode": pmap.mode},
        "hosts": [mf.this_host("all" if args.profile == "single" else "driver")],
        "network": None if args.profile == "single" else mf.network_baseline(router_host, args.iperf3),
        "notes": "",
    }
    try:
        t0 = time.monotonic()
        if args.figure == "f2":
            rates = [float(x) for x in args.insert_rates.split(",")]
            notes += [f"preload={args.preload}", f"insert_rates={rates}", f"probes_per_rate={args.probes}",
                      f"probe_timeout_s={args.probe_timeout_s}", f"poll_ms={args.poll_ms}"]
            man["notes"] = "; ".join(notes + [args.notes])
            w.manifest(man)
            preload(t, args.preload)
            summary = run_freshness(t, background, w, base=base, preloaded=args.preload, plan=ProbePlan(
                rates, args.probes, args.probe_timeout_s, args.probe_gap_s, args.poll_ms / 1000,
                cfg["VS_TAIL_BUFFER_ENABLED"] == "true"))
        else:
            steps = read_steps(rb_path, args.slice)
            notes += [f"queries={len(queries)}", f"search_every={args.search_every}"]
            if args.slice:
                notes.append(f"slice={args.slice} steps")
            man["notes"] = "; ".join(notes + [args.notes])
            w.manifest(man)
            summary = run_runbook(t, w, steps=steps, queries=queries, gt_dir=args.gt, placement_mode=pmap.mode,
                                  search_every=args.search_every, barrier=not args.no_barrier)
        log.info("run %s done in %.1fs: %s", rid, time.monotonic() - t0, summary)
        man["finished_utc"] = mf.utc_now()
        w.manifest(man)
    finally:
        w.close()
        log.removeHandler(handler)
        handler.close()
    validate_run(w.dir)
    return w.dir


def preload(t: Target, n: int, chunk: int = 10_000) -> None:
    """Inserts rows [0, n) and waits until every replica has applied them."""
    pending: dict[int, int] = {}
    for s in range(0, n, chunk):
        next_offsets(t.producer.send({"op": "insert", "ns": t.namespace, "start": s, "end": min(n, s + chunk)}), pending)
    if pending:
        t.offsets.wait_applied(pending, t.barrier_timeout_s)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)
    main()
