"""Runbook execution against the system (F1, F4, F5): writes through the producer, searches
through the router, recall against M7's per-step ground truth.

Before each search step the driver waits until every reachable replica has applied every write
so far (the barrier). F1 then measures what the index returns, not how far behind it is; F2
measures the lag on its own. --no-barrier turns it off and the recall includes the lag.
"""

from __future__ import annotations

import logging
import os
import time
from collections import Counter
from dataclasses import dataclass
from typing import Any

import numpy as np

from .client import Offsets, Router, next_offsets
from .recall import K, query_recall, read_gt, recall_at_k
from .writers import RunWriter

log = logging.getLogger("driver")


@dataclass
class Target:
    """Everything the driver touches, so tests can swap in the fake router."""
    router: Router
    offsets: Offsets
    producer: Any  # client.Producer or fakerouter.FakeProducer: send(cmd) -> reply
    namespace: str = "default"
    ef_search: int = 0
    min_coverage: float = 0.0
    barrier_timeout_s: float = 600.0


def run_runbook(t: Target, w: RunWriter, *, steps: list[dict], queries: np.ndarray, gt_dir: str,
                placement_mode: str, search_every: int = 1, barrier: bool = True) -> dict:
    """Executes steps, writing steps.jsonl and latency.jsonl. Returns a summary for the log."""
    live, searches = 0, 0
    pending: dict[int, int] = {}  # partition -> offset every replica must pass before the next search
    errors: Counter[str] = Counter()
    reachable, coverage = _reachability(t.router)  # write steps repeat the last search step's view
    for s in steps:
        t0 = time.perf_counter()
        rec = {"step": s["step"], "op": s["op"], "n": 0, "live_set": 0, "recall_at_10": None, "coverage": 1.0,
               "missing_partitions": [], "wall_ms": 0.0, "shards_reachable": 0, "placement_mode": placement_mode}
        if s["op"] in ("insert", "delete"):
            rep = t.producer.send({"op": s["op"], "ns": t.namespace, "start": s["start"], "end": s["end"]})
            next_offsets(rep, pending)
            rec["n"] = rep["n"]
            live += rep["n"] if s["op"] == "insert" else -rep["n"]
        else:
            searches += 1
            if barrier and pending:
                t.offsets.wait_applied(pending, t.barrier_timeout_s)
            reachable, coverage = _reachability(t.router)
            if (searches - 1) % search_every == 0:
                _search_step(t, w, s["step"], queries, read_gt(gt_dir, s["step"]), rec, errors)
        rec["shards_reachable"] = reachable
        if rec["n"] == 0 or s["op"] != "search":
            rec["coverage"] = coverage
        rec["live_set"] = live
        rec["wall_ms"] = (time.perf_counter() - t0) * 1000
        w.write("steps.jsonl", rec)
    if errors:
        log.warning("router errors: %s", dict(errors))
    return {"live": live, "searches": searches, "errors": dict(errors)}


def _reachability(router: Router) -> tuple[int, float]:
    """(shards with a reachable replica, that as a fraction of all shards), per ClusterStatus."""
    rows = router.cluster_status().replicas
    total = {r.shard_id for r in rows}
    up = {r.shard_id for r in rows if r.reachable}
    return len(up), (len(up) / len(total) if total else 1.0)


def _search_step(t: Target, w: RunWriter, step: int, queries: np.ndarray, gt: np.ndarray, rec: dict,
                 errors: Counter) -> None:
    results, covs, missing = [], [], set()
    for qi, q in enumerate(queries):
        r = t.router.search(t.namespace, q, K, min_coverage=t.min_coverage, ef_search=t.ef_search)
        if r.error:
            errors[r.error] += 1
        results.append(r.ids)
        covs.append(r.coverage)
        missing.update(r.missing_partitions)
        w.write("latency.jsonl", {"step": step, "query_idx": qi, "latency_us": r.latency_us,
                                  "shards_touched": r.shards_touched, "coverage": r.coverage,
                                  "degraded": r.degraded, "recall_at_10": query_recall(r.ids, gt[qi])})
    rec["n"] = len(queries)
    rec["recall_at_10"] = recall_at_k(results, gt)
    rec["coverage"] = float(np.mean(covs))
    rec["missing_partitions"] = sorted(missing)


def read_steps(path: str, limit: int | None = None) -> list[dict]:
    import json
    out = []
    with open(path) as f:
        for line in f:
            out.append(json.loads(line))
            if limit is not None and len(out) >= limit:
                break
    return out


def gt_query_count(gt_dir: str) -> int:
    import json
    meta = sorted(f for f in os.listdir(gt_dir) if f.endswith(".json"))
    return int(json.load(open(os.path.join(gt_dir, meta[0])))["queries"])
