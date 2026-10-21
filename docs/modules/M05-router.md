# M5 — Query router, merge, admin

**Tier 2 · depends on M0, M2 · Track A · Week 3 (coverage semantics land week 6)**

## Purpose

The query entry point and the home of contribution (c)'s degraded-results contract. Fans a query out
to the shards that can answer it, merges top-k, fails over between replicas, and — critically —
**tells the client what it did not see**. A search engine that silently returns 60% of its data is
the failure mode this module exists to prevent.

## Owned paths

```
cmd/router/
├── main.go
├── server.go                  # Router service
├── fanout.go                  # partition -> shard -> replica selection, deadlines
├── coverage.go                # coverage computation + min_coverage enforcement
└── internal/fakeshard/        # in-process fake Shard server — YOUR MAIN TEST TOOL
cmd/admin/                     # Admin service + CLI (placement map, MovePartition, status)
internal/merge/                # k-way top-k merge; pure library, heavily unit-tested
```

## The services you implement (verbatim from M0)

```protobuf
service Router {
  rpc Search (SearchRequest) returns (SearchResponse);
  rpc Health (HealthRequest) returns (HealthResponse);
}
message SearchRequest {
  string namespace = 1; repeated float query = 2; uint32 k = 3;
  uint64 min_offset = 4;      // freshness floor; 0 = don't care
  float  min_coverage = 5;    // 0 = accept degraded; 1.0 = require full coverage
  uint32 ef_search = 6;
}
message SearchResponse {
  repeated Neighbor neighbors = 1;
  float coverage = 2;                      // shards_ok / shards_total
  repeated uint32 missing_partitions = 3;
  bool  degraded = 4;
  uint32 shards_touched = 5;               // F5 reads this
  uint32 placement_map_version = 6;
}

service Admin {
  rpc GetPlacementMap (GetPlacementMapRequest) returns (PlacementMap);
  rpc MovePartition   (MovePartitionRequest)   returns (MovePartitionResponse);
  rpc ClusterStatus   (ClusterStatusRequest)   returns (ClusterStatusResponse);
}
```

## The service you call (verbatim from M0)

```protobuf
service Shard {
  rpc Search          (ShardSearchRequest)   returns (ShardSearchResponse);
  rpc AppliedOffset   (AppliedOffsetRequest) returns (AppliedOffsetResponse);
  rpc SetPlacementMap (PlacementMap)         returns (SetPlacementMapResponse);
  rpc Health          (HealthRequest)        returns (HealthResponse);
}
message ShardSearchRequest {
  string namespace = 1; repeated float query = 2; uint32 k = 3;
  repeated uint32 partitions = 4; uint64 min_offset = 5; uint32 ef_search = 6;
}
message ShardSearchResponse {
  repeated Neighbor neighbors = 1; uint64 applied_offset = 2;
  repeated uint32 partitions_searched = 3; bool from_tail_buffer = 4;
}
```

Shard errors you must handle: `UNAVAILABLE` (min_offset unmet, or shard down → try the next
replica), `INVALID_ARGUMENT` (your placement map is stale → log loudly, refresh), deadline exceeded
(treat as unavailable).

From M2 you use `PlacementMap` / `ShardFor` / `PartitionsFor` / `WithMove` — you do **not** compute
partitions for vectors. Queries are not placed; they are routed.

Config keys: `VS_SHARD_ADDR_TEMPLATE` (`shard-%d-r%d:50051`), `VS_SHARD_COUNT`,
`VS_REPLICATION_FACTOR`, `VS_PARTITIONS`, `VS_PLACEMENT_MODE`, `VS_ROUTER_FANOUT_TIMEOUT_MS`,
`VS_ROUTER_MIN_COVERAGE`, `VS_ROUTER_PROBE` (ADR-004), `VS_REPLICA_SELECT`, `VS_INDEX_EF_SEARCH`, `VS_METRICS_ADDR`.

## Fan-out logic

1. **Which shards?**
   - Hash mode: every shard, every query. Fan-out = N by construction.
   - Centroid mode: the shards owning the partitions nearest the query (take the top-`probe`
     centroids; make `probe` configurable and record it — it is an F5 axis).
2. **Which replica?** `VS_REPLICA_SELECT=offset_then_latency` by default: filter replicas whose
   `min_applied_offset ≥ min_offset`, then pick the lowest observed latency. Cache applied offsets
   with a short TTL — querying `AppliedOffset` before every search doubles the RPC count and would
   contaminate F5.
3. **Deadline.** Each shard RPC gets `VS_ROUTER_FANOUT_TIMEOUT_MS`. A slow shard must not hold the
   query past it; that is tail amplification and F5 is supposed to measure it, not hide it.
4. **Failover first, degrade second** (PROJECT_PLAN §4.5): try the other replica of a shard before
   declaring it missing. Degrade only when **every** replica of a shard is unreachable.

## The degraded-results contract (week 6 — the part that matters)

- `coverage = shards_ok / shards_total`, computed from which shards actually returned.
- `missing_partitions` lists every partition owned by an unreachable shard.
- `degraded = coverage < 1.0`.
- **Default behaviour is to return degraded results with metadata**, not to fail.
- If `coverage < max(request.min_coverage, VS_ROUTER_MIN_COVERAGE)` → fail with
  `FAILED_PRECONDITION`, putting the achieved coverage in the status detail.
- `shards_touched` is set on every response, success or degraded. F5 plots it.

## Merge (`internal/merge`)

k-way merge of sorted neighbour lists into a global top-k. Pure, no I/O, no gRPC — the easiest thing
in the repo to unit-test exhaustively, and worth doing so because a merge bug shows up as a quiet
recall loss that looks like an index problem.

Edge cases that must have tests: duplicate ids across shards (keep the nearest, count once); fewer
than k total results; empty responses; ties in distance (stable, deterministic ordering); one shard
returning more than k.

## MovePartition (F6, stretch)

`WithMove` the map (version+1), push it to the new owner, let its consumer replay that partition,
then push to the old owner so it stops serving. Record each transition to `events.jsonl` via the
Admin response so M11 can annotate F6. The recall dip during handover is the measurement — do not
try to make it zero.

## How to test with no other module present

**`cmd/router/internal/fakeshard/` is the point of this module's design.** An in-process gRPC server
implementing `Shard`, with knobs for: fixed neighbour lists, artificial latency, a chosen
`applied_offset`, and "refuse all requests" to simulate a dead shard. With it you can test every
fan-out, failover, coverage and `min_coverage` path **without Redpanda, without a sidecar, without
Docker**. Build it first, before the real fan-out.

Coverage tests to write against it: all shards up (coverage 1.0); one replica of one shard down
(coverage still 1.0 — this is the PROJECT_PLAN §13 check); both replicas of one shard down
(coverage = (N-1)/N, correct `missing_partitions`); `min_coverage` unmet → `FAILED_PRECONDITION`;
one shard slow past the deadline (counts as missing, query still returns).

## Done criteria

- [ ] Fan-out works in both placement modes; `shards_touched` reflects reality (= N for hash, < N
      for centroid).
- [ ] Replica failover: killing one replica of a shard does **not** reduce coverage.
- [ ] Killing both replicas of a shard gives coverage matching ground truth and the right
      `missing_partitions`.
- [ ] `min_coverage` enforced; `min_offset` honoured via replica selection.
- [ ] Merge unit tests cover duplicates, ties, short lists, and over-long lists.
- [ ] Sharded recall within ±1% of single-node recall on static load (week-3 exit check).
- [ ] `MovePartition` bumps the version, pushes it, and the move completes (week 7, if F6 is a go).
- [ ] `go test ./cmd/router/... ./internal/merge/... -race` green using only fakeshard.

## Out of scope

Index internals (M1), choosing a partition for a *vector* (M2), consumption and replay (M3), the
shard service itself (M4), the compose topology (M6), and the experiments (M9/M11).

## Amendment (ADR-003, 2026-10-21)

Each (namespace, partition) pair is its own HNSW graph: write and search the index namespace
`index.PartitionNamespace(ns, p)` (`"ns#p"`). An applied offset is the *next* offset to apply, so
a record at offset `o` is searchable once the partition's applied offset is `> o`; to read your own
write, send `min_offset = o + 1`.
