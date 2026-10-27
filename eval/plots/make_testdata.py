"""Builds eval/plots/testdata/: a SYNTHETIC results/ tree shaped like docs/predictions.md.

    python eval/plots/make_testdata.py        # rewrites eval/plots/testdata/ deterministically

Every number here is invented. The shapes follow the pre-registered predictions (F1 flat vs.
sawtooth, F2 lag rising with rate and size, F3 two crossing lines, F4 linear vs. bimodal, F5
fan-out cost) so a plot that looks wrong on real data is a data problem, not a plotting one.
Records go through driverlib.writers.RunWriter, so the tree is schema-valid by construction.
"""

from __future__ import annotations

import os
import shutil
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from driverlib.writers import RunWriter  # noqa: E402

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "testdata")
SHA = "0" * 40
HOST = {"hostname": "synthetic", "role": "all", "cores": 8, "ram_bytes": 16 * 2**30, "disk_type": "ssd",
        "kernel": "synthetic", "docker_version": "synthetic"}
STEPS, QUERIES = 96, 40
_seq = iter(range(10_000))


def manifest(fig: str, system: str, *, shards=4, rf=2, mode="hash", config=None, notes="") -> tuple[RunWriter, dict]:
    i = next(_seq)
    rid = f"{fig}-single-20260101t{i // 60:02d}{i % 60:02d}00z-0000000"
    w = RunWriter(os.path.join(OUT, rid))
    m = {"run_id": rid, "figure": fig, "profile": "single", "system": system,
         "started_utc": "2026-01-01T00:00:00Z", "finished_utc": "2026-01-01T01:00:00Z",
         "git_sha": SHA, "git_dirty": False,
         "dataset": {"name": "sift", "slice_size": 1_000_000, "dim": 128, "metric": "l2"},
         "runbook": {"path": "synthetic", "sha256": "0" * 64, "steps": STEPS},
         "config": {"VS_PLACEMENT_MODE": mode, **(config or {})},
         "topology": {"shards": shards, "replication_factor": rf, "partitions": 64, "placement_mode": mode},
         "hosts": [HOST], "network": None, "notes": "SYNTHETIC test data; " + notes}
    w.manifest(m)
    return w, m


def step_rec(step, op, n, live, recall, *, shards=4, mode="hash", coverage=1.0, missing=()):
    return {"step": step, "op": op, "n": n, "live_set": live, "recall_at_10": recall, "coverage": coverage,
            "missing_partitions": list(missing), "wall_ms": 5.0 + n * 0.5, "shards_reachable": shards,
            "placement_mode": mode}


def lat_rec(step, q, us, touched, *, coverage=1.0, recall=None):
    rec = {"step": step, "query_idx": q, "latency_us": int(us), "shards_touched": touched, "coverage": coverage,
           "degraded": coverage < 1.0}
    if recall is not None:
        rec["recall_at_10"] = round(float(recall), 3)
    return rec


def f1(rng) -> None:
    """System flat ≈0.99, single-node flat ≈0.995, rebuild sawtooth (period 32 steps)."""
    for system, base, rebuild in [("system", 0.99, 0), ("baseline_single_node", 0.995, 0),
                                  ("baseline_rebuild", 0.99, 32)]:
        for _ in range(3):
            cfg = {"rebuild_interval_steps": str(rebuild)} if rebuild else {}
            mode = "hash" if system == "system" else "none"
            w, _ = manifest("f1", system, mode=mode, config=cfg, shards=4 if system == "system" else 1,
                            rf=2 if system == "system" else 1)
            live = 0
            for s in range(STEPS):
                if s % 2 == 0:
                    live += 1000
                    w.write("steps.jsonl", step_rec(s, "insert", 1000, live, None, mode=mode))
                    continue
                r = base + rng.normal(0, 0.002)
                if rebuild:
                    r = base - 0.6 * ((s % rebuild) / rebuild)
                w.write("steps.jsonl", step_rec(s, "search", QUERIES, live, min(r, 1.0), mode=mode))
                scale = 3000 if system == "system" else 300
                for q in range(QUERIES):
                    w.write("latency.jsonl", lat_rec(s, q, scale * rng.lognormal(0, 0.4), 4 if system == "system" else 1))
            w.close()


def f2(rng) -> None:
    """Retrievability lag rises with insert rate and graph size; inclusion lag stays small."""
    for _ in range(3):
        w, _ = manifest("f2", "system")
        i = 0
        for size in (100_000, 400_000):
            for rate in (0.0, 1000.0, 4000.0, 8000.0):
                for _ in range(15):
                    incl = 2000 + rng.exponential(500)
                    retr = incl + 5000 + 3.0 * rate + size / 100 + rng.exponential(2000 + rate)
                    timed_out = rate == 8000.0 and size == 400_000 and rng.random() < 0.2
                    t = 1_000_000 * i
                    w.write("freshness.jsonl", {
                        "probe_idx": i, "write_offset": i, "t_write_us": t,
                        "t_inclusion_us": None if timed_out else t + int(incl),
                        "t_retrievable_us": None if timed_out else t + int(retr),
                        "inclusion_lag_us": None if timed_out else int(incl),
                        "retrievability_lag_us": None if timed_out else int(retr),
                        "timed_out": bool(timed_out), "insert_rate": rate, "graph_size": size + i * 10,
                        "tail_buffer": False})
                    i += 1
        w.close()


def f3(rng) -> None:
    """Full replay ∝ size; checkpoint+tail = intercept + shallow slope. They cross near 50k."""
    for mode, interval in (("full_replay", "0"), ("checkpoint_tail", "300")):
        for size in (20_000, 50_000, 100_000, 200_000):
            for _ in range(3):
                w, _ = manifest("f3", "system", config={"VS_CHECKPOINT_INTERVAL_SEC": interval})
                total_s = size / 10_000 if mode == "full_replay" else 3.0 + size / 50_000
                total_s *= rng.normal(1, 0.05)
                t0 = 10_000_000
                w.write("events.jsonl", {"t_us": t0 - 4_000_000, "kind": "kill", "target": "shard-0-r1",
                                         "params": {"action": "stop", "signal": "SIGTERM"}, "backend": "docker_local"})
                w.write("events.jsonl", {"t_us": t0 - 200_000, "kind": "restart", "target": "sidecar-0-r1",
                                         "params": {"action": "restart"}, "backend": "docker_local"})
                w.write("events.jsonl", {"t_us": t0, "kind": "restart", "target": "shard-0-r1",
                                         "params": {"action": "restart"}, "backend": "docker_local"})
                target = size // 4
                n = 40
                for k in range(n + 5):
                    t = total_s * k / n
                    frac = min(1.0, k / n)
                    if mode == "checkpoint_tail":
                        frac = 0.0 if t < 3.0 else min(1.0, 0.8 + 0.2 * (t - 3.0) / (total_s - 3.0))
                    caught = k >= n
                    recall = round(min(0.99, 0.99 * frac), 3) if k % 4 == 0 or caught else None
                    w.write("recovery.jsonl", {"t_us": int(t * 1e6), "mode": mode, "index_size": size,
                                               "applied_offset": int(target * frac), "target_offset": target,
                                               "recall_at_10": recall, "caught_up": caught,
                                               "recall_target_met": caught or frac >= 0.95})
                w.close()


def f4(rng) -> None:
    """Hash: per-query recall ≈ fraction reachable (narrow). Centroid: bimodal, near 1 or near 0."""
    for mode in ("hash", "centroid"):
        for _ in range(3):
            w, _ = manifest("f4", "system", mode=mode)
            t = 0
            for step, k in enumerate((4, 3, 2, 1)):
                if step:
                    t += 5_000_000
                    for j in range(2):
                        w.write("events.jsonl", {"t_us": t, "kind": "kill", "target": f"shard-{4 - step}-r{j}",
                                                 "params": {"action": "kill", "signal": "SIGKILL"},
                                                 "backend": "docker_local"})
                frac = k / 4
                cov = frac
                recalls = []
                for q in range(QUERIES * 2):
                    if mode == "hash":
                        r = np.clip(frac + rng.normal(0, 0.06), 0, 1)
                    else:
                        r = np.clip((0.97 if rng.random() < frac else 0.05) + rng.normal(0, 0.03), 0, 1)
                    recalls.append(r)
                    w.write("latency.jsonl", lat_rec(step, q, 3000 * rng.lognormal(0, 0.3),
                                                     k if mode == "hash" else min(k, 2), coverage=cov, recall=r))
                missing = list(range(int(64 * (1 - frac))))
                w.write("steps.jsonl", step_rec(step, "search", QUERIES * 2, 1_000_000, float(np.mean(recalls)),
                                                shards=k, mode=mode, coverage=cov, missing=missing))
            w.close()


def f5(rng) -> None:
    """At fixed cores, p99 grows with shard count; hash touches all N, centroid ~2."""
    for mode in ("hash", "centroid"):
        for n in (1, 2, 4, 8):
            for _ in range(3):
                w, _ = manifest("f5", "system", shards=n, mode=mode)
                touched = n if mode == "hash" else min(n, 2)
                for s in range(8):
                    us = 2000 * (1 + 0.15 * touched) * rng.lognormal(0, 0.25 + 0.05 * touched, QUERIES)
                    for q in range(QUERIES):
                        w.write("latency.jsonl", lat_rec(s, q, us[q], touched))
                    rec = step_rec(s, "search", QUERIES, 1_000_000, 0.99, shards=n, mode=mode)
                    rec["wall_ms"] = float(us.sum() / 1000)
                    w.write("steps.jsonl", rec)
                w.close()


def main() -> None:
    shutil.rmtree(OUT, ignore_errors=True)
    rng = np.random.default_rng(7)
    for fn in (f1, f2, f3, f4, f5):
        fn(rng)
    print(OUT)


if __name__ == "__main__":
    main()
