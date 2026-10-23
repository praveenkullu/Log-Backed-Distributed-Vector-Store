"""Which partition a vector lives in, mirroring internal/placement (M2) for the harness.

The system never asks Python for placement: the producer places every record in Go. The driver
needs it only to restrict ground truth to the partitions one replica owns (F3) and to give the
fake router a realistic layout. The golden values in eval/tests/test_m9.py are the same ones
internal/placement/placement_test.go asserts, so the two cannot drift silently.
"""

from __future__ import annotations

import numpy as np

_FNV_OFFSET, _FNV_PRIME, _MASK = 0xCBF29CE484222325, 0x100000001B3, (1 << 64) - 1


def hash_partition(namespace: str, id_: int, partitions: int) -> int:
    """FNV-1a 64 of "namespace|decimal id", mod P (M2 hash mode)."""
    h = _FNV_OFFSET
    for b in f"{namespace}|{id_}".encode():
        h = ((h ^ b) * _FNV_PRIME) & _MASK
    return h % partitions


def read_centroids(path: str) -> np.ndarray:
    """uint32 k, uint32 d, then k*d little-endian float32 (M2's centroids file)."""
    k, d = np.fromfile(path, dtype="<u4", count=2)
    return np.fromfile(path, dtype="<f4", offset=8, count=int(k) * int(d)).reshape(int(k), int(d))


def centroid_partitions(vecs: np.ndarray, centroids: np.ndarray) -> np.ndarray:
    """Nearest centroid under L2 for each row (M2 centroid mode; ties go to the lower index).
    Computed as Go does, float32 differences squared in float64, so near-ties agree."""
    v = np.asarray(vecs, dtype=np.float32).reshape(-1, centroids.shape[1])
    c = np.asarray(centroids, dtype=np.float32)
    out = np.empty(len(v), dtype=np.int64)
    for s in range(0, len(v), 1024):
        diff = (v[s:s + 1024, None, :] - c[None, :, :]).astype(np.float64)
        out[s:s + 1024] = (diff * diff).sum(-1).argmin(1)
    return out


class Placer:
    """partition_of(ids, vecs) for one placement mode."""

    def __init__(self, mode: str, partitions: int, namespace: str, centroids: np.ndarray | None = None) -> None:
        if mode == "centroid" and centroids is None:
            raise ValueError("centroid mode needs centroids")
        self.mode, self.partitions, self.namespace, self.centroids = mode, partitions, namespace, centroids

    def partition_of(self, ids: np.ndarray, vecs: np.ndarray) -> np.ndarray:
        if self.mode == "centroid":
            return centroid_partitions(vecs, self.centroids)
        return np.array([hash_partition(self.namespace, int(i), self.partitions) for i in ids], dtype=np.int64)
