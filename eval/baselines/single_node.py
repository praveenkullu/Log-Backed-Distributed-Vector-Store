"""Single-node baseline (M8): one hnswlib index, updated incrementally, never rebuilt. The
honest upper bound for F1.

    python eval/baselines/single_node.py --profile single --data data/sift1m \
        --gt data/sift1m/gt-q1000 --runs 3

--ef-search overrides efSearch for the F1 control sweep (2026-11-05 decision: does single-node
reach the system's recall with more search effort?). The default is the contract value, which
is what F1's single-node series must use; f1.py keeps runs at any other ef out of that series.
"""

from __future__ import annotations

import argparse
import os
import sys

import hnswlib
import numpy as np

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "datasets"))
import common  # noqa: E402
import stats  # noqa: E402


class SingleNode:
    def __init__(self, dim: int, slots: int, params: dict) -> None:
        self.index = hnswlib.Index(space="l2", dim=dim)
        # Same max_elements discipline as M1: peak live set plus unreclaimed tombstones.
        self.index.init_index(max_elements=slots, M=params["M"], ef_construction=params["ef_construction"])
        self.index.set_ef(params["ef_search"])
        self.live = 0

    def insert(self, ids: np.ndarray, vecs: np.ndarray) -> None:
        self.index.add_items(vecs, ids)
        self.live += len(ids)

    def delete(self, ids: np.ndarray) -> None:
        for i in ids.tolist():
            self.index.mark_deleted(i)
        self.live -= len(ids)

    def after_step(self, step: int) -> None:
        pass

    def search(self, query: np.ndarray, k: int) -> list[int]:
        k = min(k, self.live)
        if k <= 0:
            return []
        labels, _ = self.index.knn_query(query, k=k, num_threads=1)
        return labels[0].tolist()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--profile", required=True, choices=["single", "lan", "cloud"])
    ap.add_argument("--data", required=True)
    ap.add_argument("--gt", required=True)
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--search-every", type=int, default=1)
    ap.add_argument("--ef-search", type=int, default=None,
                    help="override efSearch (control sweep only; default: the contract value)")
    ap.add_argument("--out", default=os.path.join(common.mf.ROOT, "results"))
    args = ap.parse_args()
    params = common.system_index_params()
    sweep = ""
    if args.ef_search is not None and args.ef_search != params["ef_search"]:
        if args.ef_search < 10:
            ap.error("--ef-search must be >= k (10)")
        params["ef_search"] = args.ef_search
        sweep = "ef-sweep control; "
    slots = stats.replay(os.path.join(args.data, "runbook.jsonl"))["slots_needed"]
    dim = int(np.fromfile(os.path.join(args.data, "base-clustered.fbin"), dtype="<u4", count=2)[1])
    for r in range(args.runs):
        common.execute(SingleNode(dim, slots, params), data_dir=args.data, gt_dir=args.gt, out_dir=args.out,
                       profile=args.profile, system="baseline_single_node",
                       notes=f"{sweep}single-node hnswlib run {r + 1}/{args.runs}; M={params['M']} "
                             f"efC={params['ef_construction']} efS={params['ef_search']} max_elements={slots}",
                       search_every=args.search_every,
                       config={"VS_INDEX_M": str(params["M"]), "VS_INDEX_EF_CONSTRUCTION": str(params["ef_construction"]),
                               "VS_INDEX_EF_SEARCH": str(params["ef_search"]), "VS_INDEX_MAX_ELEMENTS": str(slots)})


if __name__ == "__main__":
    main()
