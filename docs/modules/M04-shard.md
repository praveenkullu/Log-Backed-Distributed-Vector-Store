# M4 — Shard service

**Tier 2 · depends on M0, M1, M2, M3 · Track A · Weeks 2–3**

## Purpose

The deployable shard binary. This is a **wiring module**: it owns no algorithm. It composes the
index (M1), the placement map (M2) and the consumer (M3) behind the Shard gRPC service, and it is
the only place those three meet.

If you find yourself writing an algorithm here, it belongs in M1, M2 or M3.

## Owned paths

```
cmd/shard/
├── main.go        # config load, dependency construction, graceful shutdown
├── server.go      # Shard service implementation
├── search.go      # Search: partition filter + min_offset check + tail-buffer merge
└── *_test.go
```

## The service you must implement (verbatim from M0)

```protobuf
service Shard {
  rpc Search          (ShardSearchRequest)   returns (ShardSearchResponse);
  rpc AppliedOffset   (AppliedOffsetRequest) returns (AppliedOffsetResponse);
  rpc Checkpoint      (CheckpointRequest)    returns (CheckpointResponse);
  rpc SetPlacementMap (PlacementMap)         returns (SetPlacementMapResponse);
  rpc Health          (HealthRequest)        returns (HealthResponse);
}
message ShardSearchRequest {
  string namespace = 1; repeated float query = 2; uint32 k = 3;
  repeated uint32 partitions = 4; uint64 min_offset = 5; uint32 ef_search = 6;
}
message ShardSearchResponse {
  repeated Neighbor neighbors = 1;       // nearest first
  uint64 applied_offset = 2;
  repeated uint32 partitions_searched = 3;
  bool from_tail_buffer = 4;
}
message AppliedOffsetResponse {
  map<uint32, uint64> offset_by_partition = 1;
  uint64 min_applied_offset = 2;
  uint32 placement_map_version = 3;
  uint64 live_count = 4;
  uint32 tail_buffer_depth = 5;          // 0 when disabled
}
message Neighbor { uint64 id = 1; float distance = 2; uint32 partition = 3; }
```

Config keys: `VS_SHARD_ID` (required), `VS_REPLICA_ID`, `VS_INDEX_BACKEND`, `VS_METRICS_ADDR`,
plus everything M1 and M3 read (you construct them, so you pass their config through).

## Behaviour rules

- **`min_offset` is a precondition, not a hint.** If `min_applied_offset < min_offset`, return
  `UNAVAILABLE`. The router then tries another replica. Never answer a stale query silently —
  silent staleness is exactly the failure mode contribution (c) exists to eliminate.
- **`partitions` filters the search** to the listed partitions, which must be a subset of the ones
  this shard owns under the current placement map. A request naming a partition this shard does not
  own is `INVALID_ARGUMENT`, not an empty result — that mismatch means the router's map is stale and
  we want to see it loudly.
- **Always set `applied_offset` and `partitions_searched`** on every response, including empty
  results. M5 computes coverage from them and M9 records them.
- **Tail buffer merge (if M3 built it):** search the HNSW index, brute-force the tail buffer, merge
  by distance, truncate to k, set `from_tail_buffer` if any survivor came from the buffer.
- **`SetPlacementMap` is idempotent and version-guarded.** Accept only a strictly greater version;
  reply with the version in force. Reject a lower version rather than silently keeping your own, so
  a split-brain map shows up in the logs.
- **Writes are serialised on one goroutine.** Searches run concurrently with that writer only if the
  index implementation allows it; the `Index` contract does not require it, so guard with RWMutex
  unless M1 documents otherwise.
- **Graceful shutdown:** stop consuming, finish in-flight searches, optionally checkpoint, close the
  index. A kill -9 must also be safe — that is M3's atomic-checkpoint guarantee, and M10 will test
  it.

## Metrics to expose (M11 and the demo read these)

`vs_shard_applied_offset{partition}`, `vs_shard_live_count`, `vs_shard_tombstoned_count`,
`vs_shard_tail_buffer_depth`, `vs_shard_search_duration_seconds` (histogram),
`vs_shard_insert_batch_duration_seconds`, `vs_shard_placement_map_version`.

## How to test with no other module present

- `VS_INDEX_BACKEND=fake` + `internal/consumer/fake` → the whole service runs in-process with no
  sidecar and no broker.
- Drive it with a generated gRPC client in `cmd/shard/*_test.go`. One Redpanda container is enough
  for the integration-flavoured tests.
- **You do not need the router.** M5 is your consumer, not your dependency.

## Done criteria

- [ ] A vector produced to the log round-trips: log → consumer → index → `Search` returns it
      (the week-1 exit check).
- [ ] `min_offset` unmet → `UNAVAILABLE`; met → served. Covered by a test.
- [ ] Unknown-partition request → `INVALID_ARGUMENT`.
- [ ] `SetPlacementMap` accepts a higher version, rejects a lower one, is idempotent at equal version.
- [ ] `AppliedOffset` matches the consumer's real state under concurrent inserts.
- [ ] Deletes are reflected in search within one batch.
- [ ] Graceful shutdown and `kill -9` both leave a recoverable state.
- [ ] `go test ./cmd/shard/... -race` green with fakes only.

## Out of scope

Fan-out and merge across shards (M5), choosing a partition for a vector (M2 — you only *filter* by
partition), the index internals (M1), consumer/replay internals (M3), and the compose topology (M6).

## Amendment (ADR-003, 2026-10-21)

Each (namespace, partition) pair is its own HNSW graph: write and search the index namespace
`index.PartitionNamespace(ns, p)` (`"ns#p"`). An applied offset is the *next* offset to apply, so
a record at offset `o` is searchable once the partition's applied offset is `> o`; to read your own
write, send `min_offset = o + 1`.
