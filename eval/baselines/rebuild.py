"""Periodic-rebuild baseline (M8): the sawtooth F1 contrasts against.

Every `interval` runbook steps the index is thrown away and rebuilt from the current live set;
the rebuild time is counted in that step's wall_ms, because the cost is the point. Between
rebuilds, new inserts are invisible (recall decays), while deletes are applied immediately
with mark_deleted, as any real rebuild-based system filters deleted ids. So the sawtooth comes
from insert staleness alone and is not inflated by returning deleted vectors.

    python eval/baselines/rebuild.py --profile single --data data/sift1m \
        --gt data/sift1m/gt-q1000 --intervals 64,128,256 --runs 3
"""

from __future__ import annotations

import argparse
import os
import sys

import hnswlib
import numpy as np

sys.path.insert(0, os.path.dirname(__file__))
import common  # noqa: E402


class Rebuild:
    def __init__(self, n_rows: int, dim: int, interval: int, params: dict) -> None:
        self.dim, self.interval, self.params = dim, interval, params
        self.live = np.zeros(n_rows, dtype=bool)
        self.rows = np.zeros((n_rows, dim), dtype=np.float32)
        self.index: hnswlib.Index | None = None
        self.in_index = 0  # live vectors the current index can return

    def insert(self, ids: np.ndarray, vecs: np.ndarray) -> None:
        self.rows[ids] = vecs
        self.live[ids] = True  # not searchable until the next rebuild

    def delete(self, ids: np.ndarray) -> None:
        self.live[ids] = False
        if self.index is None:
            return
        for i in ids.tolist():
            try:
                self.index.mark_deleted(i)
                self.in_index -= 1
            except RuntimeError:
                pass  # inserted after the last rebuild: was never in the index

    def after_step(self, step: int) -> None:
        if (step + 1) % self.interval == 0:
            self.rebuild()

    def rebuild(self) -> None:
        ids = np.flatnonzero(self.live).astype(np.uint64)
        idx = hnswlib.Index(space="l2", dim=self.dim)
        idx.init_index(max_elements=max(1, len(ids)), M=self.params["M"],
                       ef_construction=self.params["ef_construction"])
        idx.set_ef(self.params["ef_search"])
        if len(ids):
            idx.add_items(self.rows[ids.astype(np.int64)], ids)
        self.index, self.in_index = idx, len(ids)

    def search(self, query: np.ndarray, k: int) -> list[int]:
        k = min(k, self.in_index)
        if self.index is None or k <= 0:
            return []
        labels, _ = self.index.knn_query(query, k=k, num_threads=1)
        return labels[0].tolist()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--profile", required=True, choices=["single", "lan", "cloud"])
    ap.add_argument("--data", required=True)
    ap.add_argument("--gt", required=True)
    ap.add_argument("--intervals", default="64,128,256", help="rebuild every N runbook steps")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--search-every", type=int, default=1)
    ap.add_argument("--out", default=os.path.join(common.mf.ROOT, "results"))
    args = ap.parse_args()
    params = common.system_index_params()
    n, dim = (int(x) for x in np.fromfile(os.path.join(args.data, "base-clustered.fbin"), dtype="<u4", count=2))
    for interval in (int(x) for x in args.intervals.split(",")):
        for r in range(args.runs):
            common.execute(Rebuild(n, dim, interval, params), data_dir=args.data, gt_dir=args.gt,
                           out_dir=args.out, profile=args.profile, system="baseline_rebuild",
                           notes=f"rebuild every {interval} steps, run {r + 1}/{args.runs}; M={params['M']} "
                                 f"efC={params['ef_construction']} efS={params['ef_search']}",
                           search_every=args.search_every,
                           config={"VS_INDEX_M": str(params["M"]),
                                   "VS_INDEX_EF_CONSTRUCTION": str(params["ef_construction"]),
                                   "VS_INDEX_EF_SEARCH": str(params["ef_search"]),
                                   "rebuild_interval_steps": str(interval)})


if __name__ == "__main__":
    main()
