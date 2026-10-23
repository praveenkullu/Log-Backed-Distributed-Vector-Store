"""One search pass through the router: coverage, and recall against (a) exact GT over everything
inserted and (b) exact GT over the partitions the router reported as covered."""
import json, sys
import grpc, numpy as np
sys.path[:0] = ["/app", "/app/proto/gen/python"]
from vectorstore.v1 import router_pb2 as rp, router_pb2_grpc as rg
from eval.driverlib.placement import Placer
from eval.driverlib.recovery import exact_gt
from eval.baselines.common import recall_at_k

N, Q, P = int(sys.argv[1]), int(sys.argv[2]), 64
base = np.fromfile("/dataset/base-clustered.fbin", dtype=np.float32, offset=8, count=N * 128).reshape(N, 128)
qs = np.fromfile("/dataset/query.fbin", dtype=np.float32, offset=8).reshape(-1, 128)[:Q]
ids = np.arange(N)
parts = Placer("hash", P, "default").partition_of(ids, base)
full = exact_gt(ids, base, qs)
ro = rg.RouterStub(grpc.insecure_channel("router:50052"))
got, covs, missing = [], [], set()
for q in qs:
    r = ro.Search(rp.SearchRequest(namespace="default", query=q.tolist(), k=10), timeout=10)
    got.append([n.id for n in r.neighbors]); covs.append(r.coverage); missing |= set(r.missing_partitions)
covered = ids[~np.isin(parts, sorted(missing))]
gt_cov = exact_gt(covered, base[covered], qs)
print(json.dumps({"coverage_min": min(covs), "coverage_max": max(covs), "missing_partitions": len(missing),
                  "recall_full_gt": round(float(recall_at_k(got, full)), 4),
                  "recall_covered_gt": round(float(recall_at_k(got, gt_cov)), 4),
                  "expected_full_recall_if_exact": round(len(covered) and float(recall_at_k(gt_cov.tolist(), full)), 4)}))
