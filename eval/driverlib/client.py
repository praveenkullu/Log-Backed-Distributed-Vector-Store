"""The driver's view of the system: router search, replica applied offsets, and the producer.

Every latency is taken here, on the driver's monotonic clock (PROJECT_PLAN §5 rule 3).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from dataclasses import dataclass, field

import grpc
from google.rpc import status_pb2

from . import manifest as mf

_STUBS = os.path.join(mf.ROOT, "proto", "gen", "python")
if _STUBS not in sys.path:
    sys.path.insert(0, _STUBS)
from vectorstore.v1 import (admin_pb2, admin_pb2_grpc, common_pb2, router_pb2, router_pb2_grpc,  # noqa: E402
                            shard_pb2, shard_pb2_grpc)

__all__ = ["admin_pb2", "common_pb2", "router_pb2", "shard_pb2", "shard_pb2_grpc", "Router", "Offsets", "Producer",
           "SearchResult", "mono_us"]


def mono_us() -> int:
    return time.monotonic_ns() // 1000


@dataclass
class SearchResult:
    ids: list[int]
    latency_us: int
    coverage: float
    missing_partitions: list[int]
    degraded: bool
    shards_touched: int
    error: str | None = None  # grpc status code name when the router refused the query


def _coverage_detail(err: grpc.RpcError) -> router_pb2.CoverageDetail | None:
    for key, value in err.trailing_metadata() or ():
        if key == "grpc-status-details-bin":
            st = status_pb2.Status.FromString(value)
            for any_ in st.details:
                cd = router_pb2.CoverageDetail()
                if any_.Unpack(cd):
                    return cd
    return None


class Router:
    """Router.Search plus the Admin calls the driver needs. One channel, reused."""

    def __init__(self, addr: str, timeout_s: float) -> None:
        self.channel = grpc.insecure_channel(addr)
        self.router = router_pb2_grpc.RouterStub(self.channel)
        self.admin = admin_pb2_grpc.AdminStub(self.channel)
        self.timeout_s = timeout_s

    def wait_ready(self, timeout_s: float) -> None:
        grpc.channel_ready_future(self.channel).result(timeout=timeout_s)

    def search(self, namespace: str, query, k: int, min_offset: int = 0, min_coverage: float = 0.0,
               ef_search: int = 0) -> SearchResult:
        req = router_pb2.SearchRequest(namespace=namespace, query=query, k=k, min_offset=min_offset,
                                       min_coverage=min_coverage, ef_search=ef_search)
        t0 = time.monotonic_ns()
        try:
            r = self.router.Search(req, timeout=self.timeout_s)
        except grpc.RpcError as e:
            lat = (time.monotonic_ns() - t0) // 1000
            code = e.code()
            if code == grpc.StatusCode.FAILED_PRECONDITION:
                # min_coverage unmet: the router says what it did reach (Contract 1).
                cd = _coverage_detail(e)
                cov = float(cd.coverage) if cd else 0.0
                missing = sorted(cd.missing_partitions) if cd else []
                return SearchResult([], lat, cov, missing, True, 0, code.name)
            if code in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
                return SearchResult([], lat, 0.0, [], True, 0, code.name)
            raise  # anything else is a bug in the driver or the router: fail loudly
        lat = (time.monotonic_ns() - t0) // 1000
        return SearchResult([n.id for n in r.neighbors], lat, float(r.coverage), sorted(r.missing_partitions),
                            bool(r.degraded), int(r.shards_touched))

    def placement_map(self) -> admin_pb2.PlacementMap:
        return self.admin.GetPlacementMap(admin_pb2.GetPlacementMapRequest(), timeout=self.timeout_s)

    def cluster_status(self) -> admin_pb2.ClusterStatusResponse:
        return self.admin.ClusterStatus(admin_pb2.ClusterStatusRequest(), timeout=self.timeout_s)

    def shards_reachable(self) -> int:
        """Shards with at least one reachable replica, as the router sees them."""
        return len({r.shard_id for r in self.cluster_status().replicas if r.reachable})

    def close(self) -> None:
        self.channel.close()


@dataclass
class Offsets:
    """Shard.AppliedOffset on every replica. An applied offset is the NEXT offset to apply, so a
    record at offset o is applied once the value is > o (ADR-003).

    addrs maps replica name (shard-{i}-r{j}) to address; the template comes from
    VS_SHARD_ADDR_TEMPLATE, the same key the router dials with."""

    addrs: dict[str, str]
    timeout_s: float
    _stubs: dict = field(default_factory=dict)
    _owners: dict = field(default_factory=dict)  # partition -> replicas that reported it

    @classmethod
    def from_template(cls, template: str, shards: int, rf: int, timeout_s: float) -> "Offsets":
        return cls({f"shard-{i}-r{j}": template % (i, j) for i in range(shards) for j in range(rf)}, timeout_s)

    def _applied(self, name: str) -> dict[int, int] | None:
        """One replica's {partition: applied}, or None if it is unreachable."""
        stub = self._stubs.get(name)
        if stub is None:
            stub = self._stubs[name] = shard_pb2_grpc.ShardStub(grpc.insecure_channel(self.addrs[name]))
        try:
            r = stub.AppliedOffset(shard_pb2.AppliedOffsetRequest(), timeout=self.timeout_s)
        except grpc.RpcError:
            return None
        return {int(p): int(o) for p, o in r.offset_by_partition.items()}

    def poll(self) -> dict[str, dict[int, int]]:
        """replica -> {partition: applied}. Unreachable replicas are left out."""
        out = {}
        for name in self.addrs:
            offs = self._applied(name)
            if offs is not None:
                out[name] = offs
        return out

    def applied_past(self, part: int, off: int) -> bool:
        """True once some replica owning `part` has applied offset `off` (F2 inclusion).

        Asks only the partition's owners, one at a time, and stops at the first one past `off`.
        A full poll() asks every replica before looking, which on Profile S made inclusion
        detection one 8-RPC cycle late (about 20-30 ms) and put it after retrievability."""
        owners = self._owners.get(part)
        if owners is None:
            polled = self.poll()
            found = [n for n, offs in polled.items() if part in offs]
            if found:
                self._owners[part] = found
            return any(polled[n][part] > off for n in found)
        for name in owners:
            offs = self._applied(name)
            if offs is not None and offs.get(part, -1) > off:
                return True
        return False

    @staticmethod
    def slowest(polled: dict[str, dict[int, int]]) -> dict[int, int]:
        """Per partition, the least-applied reachable replica that owns it. The router may pick any
        replica, so a search is guaranteed to see a write only once this passes its offset."""
        out: dict[int, int] = {}
        for offs in polled.values():
            for p, o in offs.items():
                out[p] = min(o, out.get(p, o))
        return out

    @staticmethod
    def fastest(polled: dict[str, dict[int, int]]) -> dict[int, int]:
        """Per partition, the most-applied replica: when a write first exists in some index."""
        out: dict[int, int] = {}
        for offs in polled.values():
            for p, o in offs.items():
                out[p] = max(o, out.get(p, o))
        return out

    def wait_applied(self, target: dict[int, int], timeout_s: float, poll_s: float = 0.02) -> None:
        """Blocks until every reachable replica has applied target[p] (a next-offset) for every
        partition it owns. Raises TimeoutError: a stuck consumer must not look like low recall.

        A partition no reachable replica owns (its whole shard is down, F4) cannot be waited
        for; the router reports it missing instead, and it is skipped here."""
        deadline = time.monotonic() + timeout_s
        while True:
            have = self.slowest(self.poll())
            behind = {p: o for p, o in target.items() if p in have and have[p] < o}
            if not behind:
                return
            if time.monotonic() > deadline:
                p = min(behind)
                raise TimeoutError(f"{len(behind)} partitions not applied after {timeout_s}s "
                                   f"(partition {p}: have {have.get(p)}, need {behind[p]})")
            time.sleep(poll_s)


class Producer:
    """cmd/producer's JSON-lines protocol over a pipe (see cmd/producer/main.go)."""

    def __init__(self, cmd: list[str]) -> None:
        self.proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)

    def send(self, cmd: dict) -> dict:
        self.proc.stdin.write(json.dumps(cmd) + "\n")
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        if not line:
            raise RuntimeError(f"producer exited with {self.proc.wait()}")
        rep = json.loads(line)
        if not rep.get("ok"):
            raise RuntimeError(f"producer: {rep.get('error')} for {cmd.get('op')}")
        return rep

    def close(self) -> None:
        if self.proc.stdin:
            self.proc.stdin.close()
        self.proc.wait(timeout=30)


def next_offsets(reply: dict, into: dict[int, int]) -> None:
    """Folds a producer reply's last_offsets into a per-partition 'applied must exceed' target."""
    for p, o in reply.get("last_offsets", {}).items():
        into[int(p)] = max(into.get(int(p), 0), int(o) + 1)
