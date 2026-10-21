"""Exact ground truth for every search step of a runbook (M7).

    python eval/gt/compute.py --data data/sift1m --queries 1000 --out data/sift1m/gt-q1000

The live set changes between steps, so ground truth computed once against the whole dataset is
wrong for a streaming runbook (and wrong in the flattering direction). This replays the
runbook into a FAISS exact index (IndexIDMap over IndexFlatL2), adding and removing ids as the
runbook does, and searches the fixed query set at every search step.

Output per search step: step-NNNN.ibin (uint32 nq, uint32 k, then nq*k int32 ids, nearest
first, -1 where fewer than k live points exist) and step-NNNN.json
({"step", "live", "queries", "k"}). The first --queries rows of query.fbin are the query set.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time

import faiss
import numpy as np


def read_fbin(path: str) -> np.ndarray:
    n, d = np.fromfile(path, dtype="<u4", count=2)
    return np.fromfile(path, dtype="<f4", offset=8, count=int(n) * int(d)).reshape(int(n), int(d))


def write_ibin(path: str, ids: np.ndarray) -> None:
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        np.array(ids.shape, dtype="<u4").tofile(f)
        ids.astype("<i4").tofile(f)
    os.replace(tmp, path)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--data", required=True, help="directory with base-clustered.fbin, query.fbin, runbook.jsonl")
    ap.add_argument("--queries", type=int, default=10_000)
    ap.add_argument("--k", type=int, default=10)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)

    base = read_fbin(os.path.join(args.data, "base-clustered.fbin"))
    queries = np.ascontiguousarray(read_fbin(os.path.join(args.data, "query.fbin"))[: args.queries])
    index = faiss.IndexIDMap(faiss.IndexFlatL2(base.shape[1]))
    live = 0
    t0 = time.time()
    for line in open(os.path.join(args.data, "runbook.jsonl")):
        s = json.loads(line)
        if s["op"] == "insert":
            ids = np.arange(s["start"], s["end"], dtype=np.int64)
            index.add_with_ids(base[ids], ids)
            live += len(ids)
        elif s["op"] == "delete":
            ids = np.arange(s["start"], s["end"], dtype=np.int64)
            removed = index.remove_ids(ids)
            if removed != len(ids):
                sys.exit(f"step {s['step']}: removed {removed} of {len(ids)} ids")
            live -= len(ids)
        else:
            name = os.path.join(args.out, f"step-{s['step']:04d}")
            if os.path.exists(name + ".json"):
                continue  # resumable: this step is done
            _, nn = index.search(queries, args.k)
            write_ibin(name + ".ibin", nn)
            with open(name + ".json.tmp", "w") as f:
                json.dump({"step": s["step"], "live": live, "queries": len(queries), "k": args.k}, f)
            os.replace(name + ".json.tmp", name + ".json")
            print(f"step {s['step']:4d} live {live:7d} ({time.time() - t0:.0f}s)", file=sys.stderr, flush=True)


if __name__ == "__main__":
    main()
