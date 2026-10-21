"""Build the clustered streaming runbook for a dataset slice (M7).

Adapted from big-ann-benchmarks neurips23/runbooks/final_runbook_gen.py (MIT licence), the
NeurIPS'23 streaming track's final runbook: k-means the data into 64 clusters, permute rows so
each cluster is contiguous, then run 5 rounds. Each round inserts a Dirichlet-sized share of
every cluster (one cluster per step, each followed by a search) and then deletes 50-90% of each
cluster's not-yet-deleted points (again one cluster per step, each followed by a search).

Changes from the original, all for reproducibility:
  * every random draw comes from one seeded generator (--seed), so the runbook is a pure
    function of the data and the seed;
  * output is JSON lines (eval/runbooks/README.md) instead of YAML;
  * the 64 k-means centroids are written too: they are exactly the clusters the runbook feeds,
    and centroid placement (M2) loads them, so partitions line up with clusters.

    python eval/runbooks/make_runbook.py --base data/sift1m/base.fbin --out data/sift1m
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os

import numpy as np
from scipy.cluster.vq import kmeans2, vq

ROUNDS = 5
DIRICHLET = (100, 15, 10, 5, 3)


def read_fbin(path: str) -> np.ndarray:
    n, d = np.fromfile(path, dtype="<u4", count=2)
    return np.fromfile(path, dtype="<f4", offset=8, count=int(n) * int(d)).reshape(int(n), int(d))


def write_fbin(path: str, x: np.ndarray) -> None:
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        np.array(x.shape, dtype="<u4").tofile(f)
        np.ascontiguousarray(x, dtype="<f4").tofile(f)
    os.replace(tmp, path)


def cluster_and_permute(data: np.ndarray, k: int, rng: np.random.Generator):
    sample = data[rng.choice(len(data), size=min(100_000, len(data)), replace=False)]
    centroids, _ = kmeans2(sample.astype(np.float64), k, minit="++", iter=10, seed=rng)
    labels, _ = vq(data, centroids.astype(data.dtype))
    counts = np.bincount(labels, minlength=k)
    offsets = np.concatenate([[0], np.cumsum(counts)])
    permutation = np.argsort(labels, kind="stable")  # rows of cluster c are contiguous
    return centroids.astype(np.float32), offsets, permutation


def make_steps(offsets: np.ndarray, k: int, rng: np.random.Generator):
    share = rng.dirichlet(DIRICHLET, k)
    for c in range(k):
        rng.shuffle(share[c])
    ins = offsets[:-1].copy()
    dele = offsets[:-1].copy()
    steps, live, peak = [], 0, 0

    def add(op, **kw):
        steps.append({"step": len(steps), "op": op, **kw})

    for r in range(ROUNDS):
        for c in range(k):
            delta = int((offsets[c + 1] - offsets[c]) * share[c, r])
            add("insert", start=int(ins[c]), end=int(ins[c] + delta))
            ins[c] += delta
            live += delta
            peak = max(peak, live)
            add("search")
        for c in range(k):
            delta = int(rng.uniform(0.5, 0.9) * (ins[c] - dele[c]))
            add("delete", start=int(dele[c]), end=int(dele[c] + delta))
            dele[c] += delta
            live -= delta
            add("search")
    return steps, peak


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--base", required=True, help="dataset .fbin")
    ap.add_argument("--out", required=True)
    ap.add_argument("--clusters", type=int, default=64)
    ap.add_argument("--seed", type=int, default=20231)
    args = ap.parse_args()

    rng = np.random.default_rng(args.seed)
    data = read_fbin(args.base)
    centroids, offsets, perm = cluster_and_permute(data, args.clusters, rng)
    write_fbin(os.path.join(args.out, "base-clustered.fbin"), data[perm])
    with open(os.path.join(args.out, "centroids.bin"), "wb") as f:  # M2's format
        np.array(centroids.shape, dtype="<u4").tofile(f)
        centroids.astype("<f4").tofile(f)
    np.save(os.path.join(args.out, "permutation.npy"), perm)

    steps, peak = make_steps(offsets, args.clusters, rng)
    path = os.path.join(args.out, "runbook.jsonl")
    with open(path, "w") as f:
        for s in steps:
            f.write(json.dumps(s) + "\n")
    digest = hashlib.sha256(open(path, "rb").read()).hexdigest()
    print(json.dumps({"path": path, "sha256": digest, "steps": len(steps), "peak_live": peak,
                      "cluster_sizes": np.diff(offsets).tolist()}))


if __name__ == "__main__":
    main()
