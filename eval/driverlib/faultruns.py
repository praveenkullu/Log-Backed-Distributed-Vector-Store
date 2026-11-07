"""F3 and F4: the figures that break the system through an M10 fault backend.

F3 (recovery): stop or kill one replica's shard AND its sidecar (the sidecar holds the index, so
losing only the shard would lose nothing), optionally write a tail while it is down, restart
both, then sample its applied offset and its own recall until caught up and at the recall
target (recovery.py). Whether it recovers by full replay or checkpoint + tail is the cluster's
VS_CHECKPOINT_INTERVAL_SEC (0 = full replay), so the mode is a deployment setting recorded in
the manifest, not something the driver chooses.

F4 (coverage): kill every replica of shards in a seeded order until the requested number of
shards is reachable, wait until the router sees it, search, and record per-query coverage and
recall against ground truth over everything inserted. Recall is against the FULL ground truth:
what a client loses when shards are gone is the point.

Every fault is written to events.jsonl by the backend's sink as it happens.
"""

from __future__ import annotations

import logging
import time
from collections import Counter

import numpy as np

from .client import Offsets, next_offsets
from .placement import Placer
from .recall import K
from .recovery import ReplicaRecall, exact_gt, sample_recovery
from .runner import Target, _reachability, _search_step
from .writers import RunWriter

log = logging.getLogger("driver")


def insert_range(t: Target, start: int, end: int, pending: dict[int, int], chunk: int = 10_000) -> None:
    for s in range(start, end, chunk):
        next_offsets(t.producer.send({"op": "insert", "ns": t.namespace, "start": s, "end": min(end, s + chunk)}),
                     pending)


def recovery_mode(cfg: dict) -> str:
    return "full_replay" if int(cfg["VS_CHECKPOINT_INTERVAL_SEC"]) == 0 else "checkpoint_tail"


def run_f3(t: Target, w: RunWriter, faults, *, cfg: dict, pmap, victim: str, victim_addr: str, fault: str,
           base: np.ndarray, preloaded: int, pending: dict[int, int], tail: int, downtime_s: float,
           queries: np.ndarray, recall_target: float, period_s: float, recall_every_s: float,
           timeout_s: float, recall_queries: int = 100) -> dict:
    shard_id = victim.rsplit("-r", 1)[0]
    sidecar = victim.replace("shard-", "sidecar-", 1)
    owned = sorted(int(p) for p, s in pmap.partition_to_shard.items() if s == shard_id)
    mode = recovery_mode(cfg)
    if mode == "checkpoint_tail" and fault == "kill":
        log.warning("F3 kill in checkpoint_tail mode: recovery starts from the last PERIODIC checkpoint "
                    "(VS_CHECKPOINT_INTERVAL_SEC=%s), or replays fully if none was written yet",
                    cfg["VS_CHECKPOINT_INTERVAL_SEC"])

    (faults.stop if fault == "stop" else faults.kill)(victim)
    faults.kill(sidecar)
    t_down = time.monotonic()
    insert_range(t, preloaded, preloaded + tail, pending)
    live = preloaded + tail

    # Ground truth for the victim's partitions, computed while it is down (not on recovery's clock).
    centroids = None
    if pmap.mode == "centroid":
        centroids = np.array([c.values for c in sorted(pmap.centroids, key=lambda c: c.partition)], dtype=np.float32)
    ids = np.arange(live)
    parts = Placer(pmap.mode, int(cfg["VS_PARTITIONS"]), t.namespace, centroids).partition_of(ids, base[:live])
    mine = ids[np.isin(parts, owned)]
    queries = queries[:recall_queries]  # in-recovery recall: fewer searches competing with the replay
    truth = exact_gt(mine, np.asarray(base[mine]), queries)
    target = {p: pending.get(p, 0) for p in owned}
    log.info("F3 %s: %s (%s) owns %d partitions, %d live vectors, target %d records", mode, victim, fault,
             len(owned), len(mine), sum(target.values()))

    if downtime_s > 0:
        time.sleep(max(0.0, downtime_s - (time.monotonic() - t_down)))
    faults.restart(sidecar)
    t0_us = faults.restart(victim)["t_us"]

    offsets = Offsets({victim: victim_addr}, t.offsets.timeout_s)
    recall = ReplicaRecall(victim_addr, t.namespace, owned, queries, truth, t.offsets.timeout_s, t.ef_search)
    out = sample_recovery(w, mode=mode, poll=lambda: offsets.poll().get(victim), target=target,
                          index_size=len(mine), recall=recall, recall_target=recall_target, t0_us=t0_us,
                          period_s=period_s, recall_every_s=recall_every_s, timeout_s=timeout_s)
    return {"mode": mode, "index_size": len(mine), **out}


def wait_reachable(t: Target, k: int, timeout_s: float, poll_s: float = 0.2) -> None:
    deadline = time.monotonic() + timeout_s
    while True:
        up, _ = _reachability(t.router)
        if up == k:
            return
        if time.monotonic() > deadline:
            raise TimeoutError(f"router sees {up} reachable shards after {timeout_s}s, want {k}")
        time.sleep(poll_s)


def run_f4(t: Target, w: RunWriter, faults, *, shards: int, rf: int, sweep: list[int], order: list[int],
           preloaded: int, queries: np.ndarray, gt: np.ndarray, placement_mode: str, settle_timeout_s: float) -> dict:
    """One search step per entry of sweep (reachable shard counts). Shards go down in `order`
    and come back in reverse, so a sweep need not be monotone."""
    down: list[int] = []
    errors: Counter[str] = Counter()
    for step, k in enumerate(sweep):
        if not 1 <= k <= shards:
            raise ValueError(f"reachable shards {k} not in 1..{shards}")
        while shards - len(down) > k:
            s = order[len(down)]
            for j in range(rf):
                faults.kill(f"shard-{s}-r{j}")
            down.append(s)
        while shards - len(down) < k:
            s = down.pop()
            for j in range(rf):
                faults.restart(f"shard-{s}-r{j}")
        wait_reachable(t, k, settle_timeout_s)
        t0 = time.perf_counter()
        rec = {"step": step, "op": "search", "n": 0, "live_set": preloaded, "recall_at_10": None, "coverage": 1.0,
               "missing_partitions": [], "wall_ms": 0.0, "shards_reachable": k, "placement_mode": placement_mode}
        _search_step(t, w, step, queries, gt, rec, errors)
        rec["wall_ms"] = (time.perf_counter() - t0) * 1000
        w.write("steps.jsonl", rec)
        log.info("F4 %s: %d/%d shards reachable (down %s): recall %.3f coverage %.3f", placement_mode, k, shards,
                 sorted(down), rec["recall_at_10"] or 0.0, rec["coverage"])
    if errors:
        log.warning("router errors: %s", dict(errors))
    return {"steps": len(sweep), "down_at_end": sorted(down), "errors": dict(errors)}


def full_gt(base: np.ndarray, n: int, queries: np.ndarray) -> np.ndarray:
    """Exact top-K over rows [0, n): F4's ground truth (everything inserted is live)."""
    return exact_gt(np.arange(n), np.asarray(base[:n]), queries, K)
