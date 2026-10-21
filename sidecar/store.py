"""hnswlib state for one shard: one hnswlib.Index per namespace under a shared slot budget.

No gRPC here, so the logic is testable on its own. server.py wraps it.

Capacity follows hnswlib: a tombstoned id keeps its slot until the same id is added again, so
live + tombstoned never exceeds max_elements (summed over namespaces). Each namespace's index
starts small and is grown with resize_index, never past the remaining budget.
"""

from __future__ import annotations

import json
import logging
import os
import threading
from contextlib import contextmanager
from dataclasses import dataclass, field

import hnswlib
import numpy as np

log = logging.getLogger("sidecar.store")

SPACES = {"l2": "l2", "ip": "ip", "cosine": "cosine"}
MANIFEST = "manifest.json"
SNAPSHOT_FORMAT = 1
INITIAL_NAMESPACE_CAPACITY = 1024


class AtCapacity(Exception):
    """max_elements is exhausted. Never swallowed: the shard must fail loudly."""


class NotFound(Exception):
    """MarkDelete of an id that was never added to the namespace."""


class RWLock:
    """Many readers (searches) or one writer (adds, deletes, resize, snapshot, load)."""

    def __init__(self) -> None:
        self._cond = threading.Condition()
        self._readers = 0
        self._writer = False

    @contextmanager
    def read(self):
        with self._cond:
            while self._writer:
                self._cond.wait()
            self._readers += 1
        try:
            yield
        finally:
            with self._cond:
                self._readers -= 1
                if self._readers == 0:
                    self._cond.notify_all()

    @contextmanager
    def write(self):
        with self._cond:
            while self._writer or self._readers:
                self._cond.wait()
            self._writer = True
        try:
            yield
        finally:
            with self._cond:
                self._writer = False
                self._cond.notify_all()


@dataclass
class Namespace:
    index: hnswlib.Index
    ids: set[int] = field(default_factory=set)  # every id holding a slot, tombstones included
    deleted: set[int] = field(default_factory=set)

    @property
    def live(self) -> int:
        return len(self.ids) - len(self.deleted)


@dataclass(frozen=True)
class Params:
    dim: int
    metric: str
    m: int
    ef_construction: int
    max_elements: int

    def validate(self) -> None:
        if self.dim <= 0:
            raise ValueError(f"dim must be positive, got {self.dim}")
        if self.metric not in SPACES:
            raise ValueError(f"metric must be one of {sorted(SPACES)}, got {self.metric!r}")
        if self.m < 2 or self.ef_construction <= 0 or self.max_elements <= 0:
            raise ValueError(f"bad HNSW parameters: {self}")


class Store:
    def __init__(self, params: Params) -> None:
        params.validate()
        self.params = params
        self._ns: dict[str, Namespace] = {}
        self._lock = RWLock()

    # ------------------------------------------------------------------ writes

    def add_batch(self, namespace: str, ids: np.ndarray, vecs: np.ndarray) -> None:
        """Insert or replace. All-or-nothing on AtCapacity."""
        if vecs.ndim != 2 or vecs.shape[1] != self.params.dim or len(ids) != vecs.shape[0]:
            raise ValueError(f"want {len(ids)} vectors of dim {self.params.dim}, got shape {vecs.shape}")
        if len(ids) == 0:
            return
        # Keep the last occurrence of a duplicated id: the log order wins.
        _, last = np.unique(ids[::-1], return_index=True)
        keep = np.sort(len(ids) - 1 - last)
        ids, vecs = ids[keep], vecs[keep]
        with self._lock.write():
            ns = self._ns.get(namespace)
            existing = ns.ids if ns else set()
            new = sum(1 for i in ids.tolist() if i not in existing)
            used = self._used()
            if used + new > self.params.max_elements:
                log.error("AT CAPACITY: namespace=%s used=%d new=%d max_elements=%d",
                          namespace, used, new, self.params.max_elements)
                raise AtCapacity(f"max_elements reached: {used} used + {new} new > {self.params.max_elements}")
            if ns is None:
                ns = self._new_namespace(min(INITIAL_NAMESPACE_CAPACITY, self.params.max_elements))
                self._ns[namespace] = ns
            self._ensure_room(ns, len(ns.ids) + new, used - len(ns.ids))
            ns.index.add_items(vecs, ids)  # hnswlib updates an existing label in place and unmarks it
            for i in ids.tolist():
                ns.ids.add(i)
                ns.deleted.discard(i)

    def mark_delete(self, namespace: str, id_: int) -> None:
        with self._lock.write():
            ns = self._ns.get(namespace)
            if ns is None or id_ not in ns.ids:
                raise NotFound(f"id {id_} not in namespace {namespace!r}")
            if id_ in ns.deleted:
                return
            ns.index.mark_deleted(id_)
            ns.deleted.add(id_)

    # ------------------------------------------------------------------ reads

    def search(self, namespace: str, query: np.ndarray, k: int, ef_search: int) -> tuple[np.ndarray, np.ndarray]:
        if query.shape != (self.params.dim,):
            raise ValueError(f"query must have dim {self.params.dim}, got shape {query.shape}")
        if k <= 0:
            raise ValueError(f"k must be positive, got {k}")
        with self._lock.read():
            result = self._search_locked(namespace, query, k, ef_search, may_set_ef=False)
        if result is not None:
            return result
        # set_ef is index-global, so it is changed only under the write lock.
        with self._lock.write():
            return self._search_locked(namespace, query, k, ef_search, may_set_ef=True)

    def _search_locked(self, namespace, query, k, ef_search, may_set_ef):
        """Returns None when the namespace's ef must change first (needs the write lock)."""
        ns = self._ns.get(namespace)
        k_eff = min(k, ns.live) if ns else 0
        if k_eff == 0:
            return np.empty(0, dtype=np.uint64), np.empty(0, dtype=np.float32)
        ef = max(ef_search, k_eff)
        if ns.index.ef != ef:
            if not may_set_ef:
                return None
            ns.index.set_ef(ef)
        return self._knn(ns, query, k_eff)

    def _knn(self, ns: Namespace, query: np.ndarray, k: int) -> tuple[np.ndarray, np.ndarray]:
        # Heavy deletion can leave fewer than k reachable live nodes; then hnswlib raises.
        # Shrink k rather than fail: returning fewer than k results is allowed by the contract.
        while k > 0:
            try:
                labels, dists = ns.index.knn_query(query, k=k, num_threads=1)
                return labels[0], dists[0]
            except RuntimeError:
                log.warning("knn_query found fewer than k=%d live neighbours; retrying with k=%d", k, k // 2)
                k //= 2
        return np.empty(0, dtype=np.uint64), np.empty(0, dtype=np.float32)

    def stats(self) -> dict:
        with self._lock.read():
            live = sum(ns.live for ns in self._ns.values())
            tomb = sum(len(ns.deleted) for ns in self._ns.values())
        return {"live": live, "tombstoned": tomb, "capacity": self.params.max_elements, "dim": self.params.dim}

    # ------------------------------------------------------------------ persistence

    def snapshot(self, directory: str) -> None:
        """Write one hnswlib file per namespace, then the manifest last: a directory without a
        manifest is an incomplete snapshot and Load refuses it."""
        os.makedirs(directory, exist_ok=True)
        with self._lock.write():
            entries = []
            for i, (name, ns) in enumerate(sorted(self._ns.items())):
                base = f"ns-{i:04d}"
                ns.index.save_index(os.path.join(directory, base + ".hnsw"))
                np.save(os.path.join(directory, base + ".deleted.npy"),
                        np.fromiter(sorted(ns.deleted), dtype=np.uint64, count=len(ns.deleted)))
                entries.append({"name": name, "file": base, "slots": ns.index.get_max_elements()})
            manifest = {"format": SNAPSHOT_FORMAT, "params": self.params.__dict__, "namespaces": entries}
            tmp = os.path.join(directory, MANIFEST + ".tmp")
            with open(tmp, "w") as f:
                json.dump(manifest, f)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, os.path.join(directory, MANIFEST))

    def load(self, directory: str) -> None:
        with open(os.path.join(directory, MANIFEST)) as f:
            manifest = json.load(f)
        if manifest.get("format") != SNAPSHOT_FORMAT:
            raise ValueError(f"unknown snapshot format {manifest.get('format')!r}")
        saved = manifest["params"]
        if saved["dim"] != self.params.dim or saved["metric"] != self.params.metric:
            raise ValueError(f"snapshot is dim={saved['dim']} metric={saved['metric']}, "
                             f"sidecar is dim={self.params.dim} metric={self.params.metric}")
        loaded: dict[str, Namespace] = {}
        for e in manifest["namespaces"]:
            idx = hnswlib.Index(space=SPACES[self.params.metric], dim=self.params.dim)
            idx.load_index(os.path.join(directory, e["file"] + ".hnsw"), max_elements=e["slots"])
            deleted = np.load(os.path.join(directory, e["file"] + ".deleted.npy"))
            loaded[e["name"]] = Namespace(index=idx, ids=set(idx.get_ids_list()),
                                          deleted=set(deleted.tolist()))
        used = sum(len(ns.ids) for ns in loaded.values())
        if used > self.params.max_elements:
            raise AtCapacity(f"snapshot holds {used} slots, max_elements is {self.params.max_elements}")
        with self._lock.write():
            self._ns = loaded

    # ------------------------------------------------------------------ internals

    def _used(self) -> int:
        return sum(len(ns.ids) for ns in self._ns.values())

    def _new_namespace(self, slots: int) -> Namespace:
        idx = hnswlib.Index(space=SPACES[self.params.metric], dim=self.params.dim)
        idx.init_index(max_elements=slots, ef_construction=self.params.ef_construction, M=self.params.m)
        return Namespace(index=idx)

    def _ensure_room(self, ns: Namespace, needed: int, used_elsewhere: int) -> None:
        cur = ns.index.get_max_elements()
        if needed <= cur:
            return
        ceiling = self.params.max_elements - used_elsewhere
        ns.index.resize_index(min(max(needed, 2 * cur), ceiling))
