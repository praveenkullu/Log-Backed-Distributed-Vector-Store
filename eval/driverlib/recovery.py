"""F3 recovery sampling: after M10 restarts a replica, sample its applied offset and its recall
until it has caught up and reached the recall target -> recovery.jsonl.

The recovering replica is asked directly (Shard.Search over the partitions it owns), not through
the router: the router would answer from the healthy peer and hide the recovery. Its recall is
measured against exact ground truth restricted to those partitions, computed here once, with the
one recall definition.

A replica owns many partitions, each with its own offset, so applied_offset and target_offset
are totals over the owned partitions (records applied), and caught_up means every partition
has reached its target.
"""

from __future__ import annotations

import time
from collections.abc import Callable

import grpc
import numpy as np

from .client import mono_us, shard_pb2
from vectorstore.v1 import shard_pb2_grpc
from .recall import K, recall_at_k
from .writers import RunWriter


def exact_gt(live_ids: np.ndarray, vecs: np.ndarray, queries: np.ndarray, k: int = K) -> np.ndarray:
    """Exact L2 top-k ids of live_ids for each query, padded with -1 (M7's ground-truth format)."""
    out = np.full((len(queries), k), -1, dtype=np.int64)
    if len(live_ids) == 0:
        return out
    v = vecs.astype(np.float32)
    vn = (v.astype(np.float64) ** 2).sum(1)
    for qi, q in enumerate(queries.astype(np.float64)):
        d = vn - 2 * (v @ q) + (q * q).sum()
        n = min(k, len(d))
        top = np.argpartition(d, n - 1)[:n]
        top = top[np.lexsort((live_ids[top], d[top]))]
        out[qi, :n] = live_ids[top]
    return out


class ReplicaRecall:
    """recall@10 of one replica over the partitions it owns."""

    def __init__(self, addr: str, namespace: str, partitions: list[int], queries: np.ndarray, truth: np.ndarray,
                 timeout_s: float, ef_search: int = 0) -> None:
        self.stub = shard_pb2_grpc.ShardStub(grpc.insecure_channel(addr))
        self.namespace, self.partitions, self.queries, self.truth = namespace, partitions, queries, truth
        self.timeout_s, self.ef_search = timeout_s, ef_search

    def __call__(self) -> float:
        results = []
        for q in self.queries:
            try:
                r = self.stub.Search(shard_pb2.ShardSearchRequest(namespace=self.namespace, query=q, k=K,
                                                                  partitions=self.partitions, ef_search=self.ef_search),
                                     timeout=self.timeout_s)
                results.append([n.id for n in r.neighbors])
            except grpc.RpcError:
                results.append([])  # not serving yet: the client would get nothing (ADR-006)
        return recall_at_k(results, self.truth)


def sample_recovery(w: RunWriter, *, mode: str, poll: Callable[[], dict[int, int] | None], target: dict[int, int],
                    index_size: int, recall: Callable[[], float], recall_target: float, t0_us: int,
                    period_s: float = 0.2, recall_every_s: float = 2.0, timeout_s: float = 3600.0) -> dict:
    """Samples until caught up and the recall target is met, or until timeout_s.

    poll returns the replica's {partition: applied} or None while it is unreachable; target is
    {partition: next offset it must reach}. t0_us is the driver-monotonic recovery start (the
    restart event). Returns {"caught_up_us", "recall_met_us"} (None if never reached)."""
    want = sum(target.values())
    caught_us = met_us = None
    next_recall = 0.0
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        offs = poll() or {}
        now = mono_us() - t0_us
        applied = sum(min(offs.get(p, 0), o) for p, o in target.items())
        caught = bool(offs) and all(offs.get(p, -1) >= o for p, o in target.items())
        r = None
        if time.monotonic() >= next_recall or (caught and caught_us is None):
            r = recall()
            next_recall = time.monotonic() + recall_every_s
        if caught and caught_us is None:
            caught_us = now
        if r is not None and r >= recall_target and met_us is None:
            met_us = now
        w.write("recovery.jsonl", {"t_us": now, "mode": mode, "index_size": index_size, "applied_offset": applied,
                                   "target_offset": want, "recall_at_10": r, "caught_up": caught_us is not None,
                                   "recall_target_met": met_us is not None})
        if caught_us is not None and met_us is not None:
            break
        time.sleep(period_s)
    return {"caught_up_us": caught_us, "recall_met_us": met_us}
