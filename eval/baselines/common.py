"""Shared runbook execution and THE recall@10 definition (M8). The driver (M9) imports recall
from here; there is exactly one definition in the project.
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
from typing import Iterator, Protocol

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from driverlib import manifest as mf  # noqa: E402
from driverlib.writers import RunWriter, validate_run  # noqa: E402

K = 10


def recall_at_k(results: list[list[int]], gt: np.ndarray, k: int = K) -> float:
    """Mean over queries of |result[:k] ∩ gt[:k]| / |gt[:k]|.

    gt rows are padded with -1 when fewer than k points were live; padding is not counted.
    Queries whose ground truth is empty (nothing live) are skipped, and if all are, recall is
    1.0: there was nothing to find."""
    total, n = 0.0, 0
    for res, row in zip(results, gt):
        truth = {int(x) for x in row[:k] if x >= 0}
        if not truth:
            continue
        total += len(truth & set(int(x) for x in res[:k])) / len(truth)
        n += 1
    return total / n if n else 1.0


def read_fbin(path: str) -> np.ndarray:
    n, d = np.fromfile(path, dtype="<u4", count=2)
    return np.fromfile(path, dtype="<f4", offset=8, count=int(n) * int(d)).reshape(int(n), int(d))


def read_gt(gt_dir: str, step: int) -> np.ndarray:
    raw = np.fromfile(os.path.join(gt_dir, f"step-{step:04d}.ibin"), dtype="<i4")
    return raw[2:].reshape(int(raw[0]), int(raw[1]))


def runbook(path: str) -> Iterator[dict]:
    for line in open(path):
        yield json.loads(line)


def system_index_params() -> dict:
    """The shards' HNSW parameters, read from the contract table so the baselines cannot drift
    from them (M8 done criterion: asserted in code, not just intended)."""
    text = open(os.path.join(mf.ROOT, "docs", "modules", "M00-contracts.md")).read()
    out = {}
    for key, name in (("VS_INDEX_M", "M"), ("VS_INDEX_EF_CONSTRUCTION", "ef_construction"),
                      ("VS_INDEX_EF_SEARCH", "ef_search")):
        m = re.search(rf"\| `{key}` \| `(\d+)` \|", text)
        if not m:
            raise RuntimeError(f"{key} not found in the contract table")
        out[name] = int(m.group(1))
    return out


class Engine(Protocol):
    def insert(self, ids: np.ndarray, vecs: np.ndarray) -> None: ...
    def delete(self, ids: np.ndarray) -> None: ...
    def after_step(self, step: int) -> None: ...  # e.g. a periodic rebuild
    def search(self, query: np.ndarray, k: int) -> list[int]: ...


def execute(engine: Engine, *, data_dir: str, gt_dir: str, out_dir: str, profile: str, system: str,
            notes: str, search_every: int = 1, config: dict | None = None) -> str:
    """Runs the runbook against engine and writes a schema-valid results/<run-id>/."""
    base = read_fbin(os.path.join(data_dir, "base-clustered.fbin"))
    rb_path = os.path.join(data_dir, "runbook.jsonl")
    meta = json.load(open(os.path.join(gt_dir, sorted(f for f in os.listdir(gt_dir) if f.endswith(".json"))[0])))
    queries = read_fbin(os.path.join(data_dir, "query.fbin"))[: meta["queries"]]

    sha, dirty = mf.git_state()
    rid = mf.run_id("f1", profile, sha, out_dir)
    w = RunWriter(os.path.join(out_dir, rid))
    man = {
        "run_id": rid, "figure": "f1", "profile": profile, "system": system, "started_utc": mf.utc_now(),
        "git_sha": sha, "git_dirty": dirty,
        "dataset": {"name": "sift", "slice_size": int(len(base)), "dim": int(base.shape[1]), "metric": "l2"},
        "runbook": mf.runbook_info(rb_path), "config": config or {},
        "topology": {"shards": 1, "replication_factor": 1, "partitions": 1, "placement_mode": "none"},
        "hosts": [mf.this_host("all")], "network": None,
        "notes": f"{notes}; queries={len(queries)}; search_every={search_every}",
    }
    w.manifest(man)
    live = 0
    searches = 0
    for s in runbook(rb_path):
        t0 = time.perf_counter()
        rec = {"step": s["step"], "op": s["op"], "n": 0, "live_set": 0, "recall_at_10": None, "coverage": 1.0,
               "missing_partitions": [], "wall_ms": 0.0, "shards_reachable": 1, "placement_mode": "none"}
        if s["op"] == "insert":
            ids = np.arange(s["start"], s["end"], dtype=np.uint64)
            engine.insert(ids, base[s["start"]:s["end"]])
            live += len(ids)
            rec["n"] = len(ids)
        elif s["op"] == "delete":
            ids = np.arange(s["start"], s["end"], dtype=np.uint64)
            engine.delete(ids)
            live -= len(ids)
            rec["n"] = len(ids)
        else:
            searches += 1
            if (searches - 1) % search_every == 0:
                results = []
                for qi, q in enumerate(queries):
                    q0 = time.perf_counter_ns()
                    results.append(engine.search(q, K))
                    w.write("latency.jsonl", {"step": s["step"], "query_idx": qi,
                                              "latency_us": (time.perf_counter_ns() - q0) // 1000,
                                              "shards_touched": 1, "coverage": 1.0, "degraded": False})
                rec["n"] = len(queries)
                rec["recall_at_10"] = recall_at_k(results, read_gt(gt_dir, s["step"]))
        engine.after_step(s["step"])
        rec["live_set"] = live
        rec["wall_ms"] = (time.perf_counter() - t0) * 1000
        w.write("steps.jsonl", rec)
    man["finished_utc"] = mf.utc_now()
    w.manifest(man)
    w.close()
    validate_run(w.dir)
    print(w.dir)  # the driver contract: the run directory/id is the last stdout line
    return w.dir
