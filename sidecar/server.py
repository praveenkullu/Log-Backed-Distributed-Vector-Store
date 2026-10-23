"""hnswlib gRPC sidecar (M1). One process per shard replica, as service sidecar-{i}-r{j}
(ADR-002). It holds no configuration of its own: the shard's Go client sends the index
parameters in Configure, so internal/config stays the only reader of VS_* keys.

    python sidecar/server.py --port 50100
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import threading
import uuid
from concurrent import futures

import grpc
import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "proto", "gen", "python"))
from vectorstore.v1 import sidecar_pb2 as pb  # noqa: E402
from vectorstore.v1 import sidecar_pb2_grpc as pb_grpc  # noqa: E402

from store import AtCapacity, NotFound, Params, Store  # noqa: E402

log = logging.getLogger("sidecar")

DEFAULT_PORT = 50100  # frozen by ADR-002


class Servicer(pb_grpc.IndexSidecarServicer):
    def __init__(self) -> None:
        self._mu = threading.Lock()
        self._store: Store | None = None
        self._instance = ""

    def Configure(self, request, context):
        params = Params(dim=request.dim, metric=request.metric, m=request.m,
                        ef_construction=request.ef_construction, max_elements=request.max_elements)
        try:
            store = Store(params)
        except ValueError as e:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))
        with self._mu:
            self._store, self._instance = store, uuid.uuid4().hex
            log.info("configured instance=%s %s", self._instance, params)
            return pb.ConfigureResponse(instance_id=self._instance)

    def _get(self, instance_id: str, context) -> Store:
        with self._mu:
            store, current = self._store, self._instance
        if store is None or instance_id != current:
            context.abort(grpc.StatusCode.FAILED_PRECONDITION,
                          f"sidecar instance is {current or 'unconfigured'}, request names "
                          f"{instance_id or 'none'}: the index was reset or the sidecar restarted")
        return store

    def AddBatch(self, request, context):
        store = self._get(request.instance_id, context)
        ids = np.array(request.ids, dtype=np.uint64)
        vecs = np.frombuffer(request.vectors, dtype="<f4")
        if len(ids) == 0:
            return pb.SidecarAddBatchResponse()
        if vecs.size % len(ids) != 0:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"{vecs.size} floats for {len(ids)} ids")
        with _errors(context):
            store.add_batch(request.namespace, ids, vecs.reshape(len(ids), -1))
        return pb.SidecarAddBatchResponse()

    def MarkDelete(self, request, context):
        store = self._get(request.instance_id, context)
        with _errors(context):
            store.mark_delete(request.namespace, request.id)
        return pb.SidecarMarkDeleteResponse()

    def Search(self, request, context):
        store = self._get(request.instance_id, context)
        with _errors(context):
            ids, dists = store.search(request.namespace, np.frombuffer(request.query, dtype="<f4"),
                                      request.k, request.ef_search)
        return pb.SidecarSearchResponse(ids=ids.tolist(), distances=dists.tolist())

    def SearchMany(self, request, context):
        store = self._get(request.instance_id, context)
        query = np.frombuffer(request.query, dtype="<f4")
        out = pb.SidecarSearchManyResponse()
        with _errors(context):
            for ns in request.namespaces:
                ids, dists = store.search(ns, query, request.k, request.ef_search)
                out.results.add(ids=ids.tolist(), distances=dists.tolist())
        return out

    def Stats(self, request, context):
        s = self._get(request.instance_id, context).stats()
        return pb.SidecarStatsResponse(live=s["live"], tombstoned=s["tombstoned"],
                                       capacity=s["capacity"], dim=s["dim"])

    def Snapshot(self, request, context):
        store = self._get(request.instance_id, context)
        with _errors(context):
            store.snapshot(request.dir)
        return pb.SidecarSnapshotResponse()

    def Load(self, request, context):
        store = self._get(request.instance_id, context)
        with _errors(context):
            store.load(request.dir)
        return pb.SidecarLoadResponse()


class _errors:
    """Map store exceptions to gRPC codes; the Go client maps them back to index errors."""

    def __init__(self, context) -> None:
        self.context = context

    def __enter__(self):
        return self

    def __exit__(self, typ, exc, tb):
        if exc is None:
            return False
        code = {AtCapacity: grpc.StatusCode.RESOURCE_EXHAUSTED,
                NotFound: grpc.StatusCode.NOT_FOUND,
                ValueError: grpc.StatusCode.INVALID_ARGUMENT,
                FileNotFoundError: grpc.StatusCode.NOT_FOUND}.get(typ)
        if code is None:
            log.exception("internal error")
            code = grpc.StatusCode.INTERNAL
        self.context.abort(code, str(exc))


def serve(port: int, workers: int) -> tuple[grpc.Server, int]:
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=workers),
                         options=[("grpc.max_receive_message_length", 64 << 20)])
    pb_grpc.add_IndexSidecarServicer_to_server(Servicer(), server)
    bound = server.add_insecure_port(f"[::]:{port}")
    server.start()
    return server, bound


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--port", type=int, default=DEFAULT_PORT, help="0 picks a free port")
    ap.add_argument("--workers", type=int, default=os.cpu_count() or 4)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    server, port = serve(args.port, args.workers)
    # Printed for the Go integration test, which starts the sidecar with --port 0.
    print(f"LISTENING {port}", flush=True)
    log.info("sidecar listening on port %d", port)
    server.wait_for_termination()


if __name__ == "__main__":
    main()
