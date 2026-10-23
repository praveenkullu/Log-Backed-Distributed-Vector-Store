# ADR-008 — `IndexSidecar.SearchMany` and the optional `index.MultiSearcher`

**Status:** Accepted · **Date:** 2026-10-22 · **Decider:** Claude, under the owner's delegation
**Changes:** `proto/vectorstore/v1/sidecar.proto` (new RPC), `internal/index/iface.go` (new optional
interface). Contract v1.3 → **v1.4**. `index.Index` itself is unchanged.

## Context

ADR-003 gives every (namespace, partition) its own hnswlib graph, so a shard query on Profile S
(4 shards, 64 partitions) searches 16 graphs. The shard issued one `Search` RPC per graph, in
parallel, to its Python sidecar. The first end-to-end run of M6 measured each hop on 25k vectors
(300 SIFT queries, k=10, ef=64, inside the compose network):

| hop | p50 | p99 |
|---|---|---|
| sidecar, one graph | 0.41 ms | 1.7 ms |
| shard, 16 graphs (16 RPCs) | 4.6 ms | 33 ms |
| router, 4 shards | 11.0 ms | 16 ms |

One graph costs 0.4 ms, mostly gRPC and Python per-call overhead. 16 concurrent calls are
serialised by the GIL inside a 1-CPU container, so per-call overhead, not HNSW, set the
shard's latency. This would confound F5 (fan-out cost) with a sidecar artefact, and at about
13 s per 1000-query search step it made one F1 run on the cluster take over two hours.

## Decision

1. `IndexSidecar` gains `SearchMany(instance_id, namespaces[], query, k, ef_search)`, which
   returns one `SidecarSearchResponse` per namespace in request order. Errors behave as in `Search`.
2. `internal/index` gains an **optional** interface `MultiSearcher { SearchMany(...) ([][]Neighbor, error) }`.
   The sidecar client implements it. The shard uses it when the index provides it and otherwise
   falls back to parallel `Search` calls, so `fake` and `cgo` need no change.
3. Results are identical to per-graph `Search`, which `TestSearchManyMatchesSearch` (real sidecar)
   and `TestSearchUsesMultiSearcher` (shard) check.

## Consequences

Same setup after the change: shard p50 1.65 ms (p99 3.7 ms), router p50 3.4 ms (p99 6.8 ms), with
recall unchanged (1.0 over the 20-step smoke run). The 20-step smoke run takes 44 s instead of
136 s. The graphs of one shard are now searched one after another inside a single call. That is
cheaper than the RPC fan-out it replaces, but the paper reports shard latency as one call per
shard rather than per partition.
