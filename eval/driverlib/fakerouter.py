"""In-process fake of the cluster's client surface: Router, Admin, and Shard (AppliedOffset, Search) over
real gRPC, plus a producer that speaks cmd/producer's JSON-lines protocol (M9's main test tool).

Behind it is an exact brute-force index fed by an in-memory log, so recall is meaningful. Knobs:

    lag_s           a write is applied (its partition's offset passes it) lag_s after it is produced
    search_lag_s    ...and becomes searchable search_lag_s after that
    latency_s       added to every Search
    down_shards     shard indexes that do not answer: their partitions are missing, coverage drops
    errors          grpc.StatusCode values raised by the next Search calls, in order
    replica_down    the Shard service answers UNAVAILABLE (a killed replica, F3)
    lose_index(r)   the index is lost and the log replays from 0 at r records/s (F3 recovery)

    with FakeCluster(base, partitions=8, shards=2) as fc:
        router = client.Router(fc.addr, 5.0)
        offsets = client.Offsets({"fake": fc.addr}, 5.0)
        fc.producer().send({"op": "insert", "ns": "default", "start": 0, "end": 100})
"""

from __future__ import annotations

import threading
import time
from collections import deque
from concurrent import futures

import grpc
import numpy as np
from google.rpc import status_pb2

from .client import admin_pb2, common_pb2, router_pb2, shard_pb2
from .placement import Placer
from vectorstore.v1 import admin_pb2_grpc, router_pb2_grpc, shard_pb2_grpc


class FakeCluster:
    def __init__(self, base: np.ndarray, *, partitions: int = 8, shards: int = 2, rf: int = 2,
                 mode: str = "hash", centroids: np.ndarray | None = None, namespace: str = "default") -> None:
        self.base = np.asarray(base, dtype=np.float32)
        self.partitions, self.shards, self.rf, self.mode = partitions, shards, rf, mode
        self.placer = Placer(mode, partitions, namespace, centroids)
        self.lag_s = 0.0
        self.search_lag_s = 0.0
        self.latency_s = 0.0
        self.down_shards: set[int] = set()
        self.replica_down = False   # the fake replica (Shard service) refuses every call
        self.errors: deque[grpc.StatusCode] = deque()
        self.searches = 0

        self._mu = threading.Lock()
        self._log: list[list[tuple]] = [[] for _ in range(partitions)]  # (t_applied, t_visible, op, ns, id, vec)
        self._applied = [0] * partitions   # next offset whose t_applied has not passed
        self._visible = [0] * partitions   # next offset not yet in the index
        self._index: dict[str, dict[int, tuple[np.ndarray, int]]] = {}
        self._partition_of_id: dict[tuple[str, int], int] = {}

        self.server = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
        router_pb2_grpc.add_RouterServicer_to_server(_Router(self), self.server)
        admin_pb2_grpc.add_AdminServicer_to_server(_Admin(self), self.server)
        shard_pb2_grpc.add_ShardServicer_to_server(_Shard(self), self.server)
        port = self.server.add_insecure_port("127.0.0.1:0")  # test tool: never part of a deployment
        self.addr = f"127.0.0.1:{port}"
        self.server.start()

    def __enter__(self) -> "FakeCluster":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def close(self) -> None:
        self.server.stop(grace=None)

    def shard_of(self, p: int) -> int:
        return p % self.shards  # placement.Initial: partition p -> shard p mod N

    # --- the log ------------------------------------------------------------------------------

    def append(self, op: str, ns: str, id_: int, vec: np.ndarray | None) -> tuple[int, int]:
        with self._mu:
            if op == "insert":
                p = int(self.placer.partition_of(np.array([id_]), vec[None, :])[0])
                self._partition_of_id[(ns, id_)] = p
            else:
                p = self._partition_of_id.get((ns, id_))
                if p is None:  # never inserted: delete goes where an insert would have
                    p = int(self.placer.partition_of(np.array([id_]), self.base[id_][None, :])[0])
            log = self._log[p]
            now = time.monotonic()
            # Offsets apply in order: a later record is never applied before an earlier one.
            t_app = max(now + self.lag_s, log[-1][0] if log else 0.0)
            t_vis = max(t_app + self.search_lag_s, log[-1][1] if log else 0.0)
            log.append((t_app, t_vis, op, ns, id_, vec))
            return p, len(log) - 1

    def _advance(self) -> None:
        now = time.monotonic()
        with self._mu:
            for p, log in enumerate(self._log):
                while self._applied[p] < len(log) and log[self._applied[p]][0] <= now:
                    self._applied[p] += 1
                while self._visible[p] < len(log) and log[self._visible[p]][1] <= now:
                    _, _, op, ns, id_, vec = log[self._visible[p]]
                    idx = self._index.setdefault(ns, {})
                    if op == "insert":
                        idx[id_] = (vec, p)
                    else:
                        idx.pop(id_, None)
                    self._visible[p] += 1

    def applied(self) -> list[int]:
        self._advance()
        with self._mu:
            return list(self._applied)

    def lose_index(self, replay_per_s: float) -> None:
        """A replica lost its index and replays the whole log from offset 0 at replay_per_s
        records/s (F3's full_replay, in the fake). Records keep their order."""
        with self._mu:
            now = time.monotonic()
            order = sorted((t[0], p, o) for p, log in enumerate(self._log) for o, t in enumerate(log))
            for k, (_, p, o) in enumerate(order):
                t = now + (k + 1) / replay_per_s
                self._log[p][o] = (t, t) + self._log[p][o][2:]
            self._applied = [0] * self.partitions
            self._visible = [0] * self.partitions
            self._index.clear()

    def search(self, ns: str, query: np.ndarray, k: int,
               only: set[int] | None = None) -> tuple[list[tuple[int, float, int]], list[int]]:
        """Exact top-k over the reachable partitions (or just `only`); returns (neighbours,
        missing partitions)."""
        self._advance()
        missing = [p for p in range(self.partitions) if self.shard_of(p) in self.down_shards]
        with self._mu:
            items = [(i, v, p) for i, (v, p) in self._index.get(ns, {}).items()
                     if (p in only if only is not None else p not in missing)]
        if not items:
            return [], missing
        vecs = np.stack([v for _, v, _ in items])
        d = ((vecs - query[None, :]) ** 2).sum(1)
        order = np.lexsort((np.array([i for i, _, _ in items]), d))[:k]  # ties by id, as internal/merge
        return [(items[j][0], float(d[j]), items[j][2]) for j in order], missing

    def producer(self) -> "FakeProducer":
        return FakeProducer(self)


class FakeProducer:
    """cmd/producer's protocol, in process: rows of base are vectors, id = row."""

    def __init__(self, fc: FakeCluster) -> None:
        self.fc = fc

    def send(self, cmd: dict) -> dict:
        if "start" in cmd:
            ids = list(range(cmd["start"], cmd["end"]))
        else:
            ids = list(cmd["ids"])
        rep: dict = {"ok": True, "n": len(ids), "last_offsets": {}}
        for id_ in ids:
            vec = None
            if cmd["op"] == "insert":
                vec = np.asarray(cmd["vector"], dtype=np.float32) if "vector" in cmd else self.fc.base[id_]
            p, o = self.fc.append(cmd["op"], cmd["ns"], id_, vec)
            rep["last_offsets"][str(p)] = o
            if len(ids) == 1:
                rep["partition"], rep["offset"] = p, o
        return rep

    def close(self) -> None:
        pass


class _Router(router_pb2_grpc.RouterServicer):
    def __init__(self, fc: FakeCluster) -> None:
        self.fc = fc

    def Search(self, req, ctx):
        fc = self.fc
        fc.searches += 1
        if fc.latency_s:
            time.sleep(fc.latency_s)
        if fc.errors:
            code = fc.errors.popleft()
            if code == grpc.StatusCode.FAILED_PRECONDITION:
                self._coverage_error(ctx, 0.5, req.min_coverage, [0])
            ctx.abort(code, "injected by fakerouter")
        q = np.asarray(req.query, dtype=np.float32)
        neigh, missing = fc.search(req.namespace, q, req.k)
        up = fc.shards - len(fc.down_shards & set(range(fc.shards)))
        coverage = up / fc.shards
        if coverage < req.min_coverage:
            self._coverage_error(ctx, coverage, req.min_coverage, missing)
        return router_pb2.SearchResponse(
            neighbors=[common_pb2.Neighbor(id=i, distance=d, partition=p) for i, d, p in neigh],
            coverage=coverage, missing_partitions=missing, degraded=coverage < 1.0,
            shards_touched=fc.shards, placement_map_version=1)

    @staticmethod
    def _coverage_error(ctx, coverage: float, min_coverage: float, missing: list[int]) -> None:
        st = status_pb2.Status(code=grpc.StatusCode.FAILED_PRECONDITION.value[0], message="coverage below min")
        st.details.add().Pack(router_pb2.CoverageDetail(coverage=coverage, min_coverage=min_coverage,
                                                        missing_partitions=missing))
        ctx.set_trailing_metadata((("grpc-status-details-bin", st.SerializeToString()),))
        ctx.abort(grpc.StatusCode.FAILED_PRECONDITION, st.message)

    def Health(self, req, ctx):
        return common_pb2.HealthResponse(status=common_pb2.HealthResponse.SERVING, service_id="fakerouter")


class _Admin(admin_pb2_grpc.AdminServicer):
    def __init__(self, fc: FakeCluster) -> None:
        self.fc = fc

    def GetPlacementMap(self, req, ctx):
        fc = self.fc
        cents = [] if fc.placer.centroids is None else [
            admin_pb2.Centroid(partition=p, values=c) for p, c in enumerate(fc.placer.centroids)]
        return admin_pb2.PlacementMap(version=1, mode=fc.mode, centroids=cents,
                                      partition_to_shard={p: f"shard-{fc.shard_of(p)}" for p in range(fc.partitions)})

    def ClusterStatus(self, req, ctx):
        fc = self.fc
        applied = fc.applied()
        rows = []
        for i in range(fc.shards):
            owned = [applied[p] for p in range(fc.partitions) if fc.shard_of(p) == i]
            for j in range(fc.rf):
                rows.append(admin_pb2.ReplicaStatus(shard_id=f"shard-{i}", replica_id=j,
                                                    reachable=i not in fc.down_shards,
                                                    min_applied_offset=min(owned, default=0),
                                                    placement_map_version=1))
        return admin_pb2.ClusterStatusResponse(placement_map_version=1, replicas=rows)


class _Shard(shard_pb2_grpc.ShardServicer):
    """One fake replica that owns every partition: enough for the driver's offset polling."""

    def __init__(self, fc: FakeCluster) -> None:
        self.fc = fc

    def AppliedOffset(self, req, ctx):
        if self.fc.replica_down:
            ctx.abort(grpc.StatusCode.UNAVAILABLE, "fake replica down")
        applied = self.fc.applied()
        return shard_pb2.AppliedOffsetResponse(offset_by_partition=dict(enumerate(applied)),
                                               min_applied_offset=min(applied), placement_map_version=1)

    def Search(self, req, ctx):
        if self.fc.replica_down:
            ctx.abort(grpc.StatusCode.UNAVAILABLE, "fake replica down")
        neigh, _ = self.fc.search(req.namespace, np.asarray(req.query, dtype=np.float32), req.k,
                                  only=set(req.partitions))
        return shard_pb2.ShardSearchResponse(
            neighbors=[common_pb2.Neighbor(id=i, distance=d, partition=p) for i, d, p in neigh],
            partitions_searched=sorted(req.partitions))
