# ADR-003 — One HNSW graph per (namespace, partition); applied offset means "next offset"

**Status:** Accepted · **Date:** 2026-10-21 · **Decider:** project owner
**Changes:** adds `index.PartitionNamespace` to M0's `internal/index` package and clarifies the
meaning of applied offsets (Contracts 1 and 2). No wire change. Contract version v1.1 → **v1.2**.

## Context

The router asks each shard for specific partitions (`ShardSearchRequest.partitions`), and every
returned `Neighbor` carries its `partition`. But `index.Index` has no notion of partitions: it
knows only namespaces. In centroid mode a query targets a few partitions out of the 16 or so a
shard owns, so the filter has to be exact and cheap.

## Options

1. **One graph per (namespace, partition).** The shard stores partition `p` of namespace `ns`
   under the index namespace `index.PartitionNamespace(ns, p)` = `"ns#p"`, searches the requested
   partitions in parallel and merges the results. Filtering is exact; centroid mode really skips
   work, and moving or recovering a partition touches only its own graph.
2. **One graph per shard** with post-filtering (search with an inflated k, drop other
   partitions). Cheapest in hash mode, but in centroid mode most results are thrown away and
   recall drops.

## Decision

Option 1.

## Consequences

- **CPU.** In hash mode a shard query runs one search per owned partition (16 at N = 4, P = 64)
  over graphs about 1/16 the size. That costs roughly 4–6× the search CPU of one large graph, and
  peak QPS in F5 is lower than a one-graph design would give. The paper's F5 discussion says so.
- **Recall.** Several small graphs, each searched at the same `ef`, explore more of the data than
  one large graph, so the system may match or slightly beat single-node hnswlib in F1. The F1
  prediction says beating it would mean a measurement error; under this design a small edge is
  expected instead, and the paper reports it as an effect of index granularity.
- **Applied offsets.** An applied offset is the **next** offset to apply, the Kafka convention: a
  record at offset `o` in partition `p` is applied and searchable once
  `offset_by_partition[p] > o`. So a driver that wants to see its own write sends
  `min_offset = o + 1`. `min_applied_offset` is the minimum over the shard's owned partitions, so
  the `min_offset` check is conservative. It never serves a stale result, though it may refuse a
  fresh one.
