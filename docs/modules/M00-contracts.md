# M0 — Contracts & scaffolding

**Tier 0 · blocks every other module · Track: both people · Week 1, days 1–3**

> This module produces no behaviour. It produces the vocabulary every other module speaks.
> It is reviewed by **both** team members before merge, because an error here is inherited by all
> twelve downstream modules.

## Purpose

Freeze, in one PR, every interface that crosses a module boundary: gRPC services, the Go index
interface, the config key table, service/consumer-group names, and the results schema. After this
merges, no module needs to ask another what something is called.

## Owned paths

```
proto/vectorstore/v1/{shard,router,admin,common}.proto
internal/config/
internal/index/iface.go          # the interface ONLY; impls belong to M1
internal/index/fake/             # in-memory brute-force Index, for M3 and M4 tests
internal/index/indextest/        # shared Index conformance suite; fake and every M1 impl run it
proto/gen/{go,python}/           # generated stubs, committed; `make proto-check` keeps them fresh
internal/metrics/
go.mod  go.sum  Makefile  .gitignore  buf.yaml (or protoc invocation in Makefile)
docs/results-schema.md  docs/predictions.md  docs/module-map.md  docs/modules/*  docs/adr/*
```

## Done criteria

- [x] `docs/predictions.md` committed and signed by both people **before any other code**
      (PROJECT_PLAN §14 step 1 — one hour, both, no exceptions).
- [x] `make proto` regenerates Go stubs and Python stubs from `proto/` deterministically.
- [x] `go build ./...` and `go vet ./...` pass on an otherwise empty repo.
- [x] `internal/index/fake` passes a recall sanity test (brute force is exact, so recall@10 = 1.0).
- [x] `make up PROFILE=single` is defined (may fail until M6 lands — the target must exist).
- [x] Every config key below resolves from env with a default, and `config.Dump()` returns the flat
      map that `manifest.json.config` requires.
- [x] A one-line pointer to `docs/module-map.md` added to `PROJECT_PLAN.md`.

---

## Contract 1 — gRPC services

Sketch, not final syntax; field numbers are fixed at implementation time and then frozen.
`namespace` is carried on every write and query (per-namespace isolation, PROJECT_CONTEXT §5).

```protobuf
// common.proto
message Vector { string namespace = 1; uint64 id = 2; repeated float values = 3; }
message Neighbor { uint64 id = 1; float distance = 2; uint32 partition = 3; }

// shard.proto — implemented by M4, consumed by M5
service Shard {
  rpc Search        (ShardSearchRequest)  returns (ShardSearchResponse);
  rpc AppliedOffset (AppliedOffsetRequest) returns (AppliedOffsetResponse);
  rpc Checkpoint    (CheckpointRequest)    returns (CheckpointResponse);
  rpc SetPlacementMap (PlacementMap)       returns (SetPlacementMapResponse);
  rpc Health        (HealthRequest)        returns (HealthResponse);
}
message ShardSearchRequest {
  string namespace = 1; repeated float query = 2; uint32 k = 3;
  repeated uint32 partitions = 4;   // which of its owned partitions to search
  uint64 min_offset = 5;            // 0 = don't care
  uint32 ef_search = 6;
}
message ShardSearchResponse {
  repeated Neighbor neighbors = 1;
  uint64 applied_offset = 2;
  repeated uint32 partitions_searched = 3;
  bool from_tail_buffer = 4;        // true if any result came from the tail buffer
}
message AppliedOffsetResponse {
  map<uint32, uint64> offset_by_partition = 1;  // partition -> applied offset
  uint64 min_applied_offset = 2;
  uint32 placement_map_version = 3;
  uint64 live_count = 4;
  uint32 tail_buffer_depth = 5;     // 0 when the buffer is disabled
}

// router.proto — implemented by M5, consumed by M9
service Router {
  rpc Search (SearchRequest) returns (SearchResponse);
  rpc Health (HealthRequest) returns (HealthResponse);
}
message SearchRequest {
  string namespace = 1; repeated float query = 2; uint32 k = 3;
  uint64 min_offset = 4;      // freshness floor; 0 = don't care
  float  min_coverage = 5;    // 0 = accept any degraded result; 1.0 = require full coverage
  uint32 ef_search = 6;
}
message SearchResponse {
  repeated Neighbor neighbors = 1;
  float coverage = 2;                       // shards_ok / shards_total
  repeated uint32 missing_partitions = 3;
  bool  degraded = 4;
  uint32 shards_touched = 5;                // F5 reads this
  uint32 placement_map_version = 6;
}

// admin.proto — implemented by M5, consumed by scripts and the F6 harness
service Admin {
  rpc GetPlacementMap (GetPlacementMapRequest) returns (PlacementMap);
  rpc MovePartition   (MovePartitionRequest)   returns (MovePartitionResponse);
  rpc ClusterStatus   (ClusterStatusRequest)   returns (ClusterStatusResponse);
}
message PlacementMap {
  uint32 version = 1;
  string mode = 2;                          // "hash" | "centroid"
  map<uint32, string> partition_to_shard = 3;  // partition -> shard id ("shard-0")
  repeated Centroid centroids = 4;          // populated in centroid mode only
}
message Centroid { uint32 partition = 1; repeated float values = 2; }
message MovePartitionRequest { uint32 partition = 1; string to_shard = 2; }
```

**Applied offsets (ADR-003).** An applied offset is the *next* offset to apply (Kafka convention).
A record at offset `o` is searchable once `offset_by_partition[p] > o`, so a driver waiting for its
own write sends `min_offset = o + 1`.

**Stale replica (ADR-004).** `Shard.Search` refusing a request for `min_offset` returns
`UNAVAILABLE` with a `google.rpc.ErrorInfo` detail: `reason "STALE_REPLICA"`, `domain
"vectorstore.v1"`, metadata `applied_offset`.

**Error semantics (frozen).** `min_coverage` not met → `FAILED_PRECONDITION` with the achieved
coverage in the status detail. `min_offset` not met by any replica → `UNAVAILABLE`. Unknown
namespace → empty result with `coverage = 1.0`, never an error.

## Contract 2 — `internal/index.Index`

**ADR-003:** each (namespace, partition) pair is its own graph. Writers and readers use the index
namespace `index.PartitionNamespace(ns, p)` (`"ns#p"`), never the bare user namespace.

The single seam between M1 (implementations) and M4 (consumer). Nothing else may import an
implementation package directly.

```go
package index

// Index is one HNSW index over one shard's vectors. Implementations are NOT required to be
// safe for concurrent Add and Search; the shard serialises writes on a single goroutine.
type Index interface {
    // Add inserts or replaces a vector. Replacement is MarkDelete + Add (hnswlib has no update).
    Add(ctx context.Context, namespace string, id uint64, vec []float32) error
    // AddBatch exists because per-vector RPC to the sidecar dominates insert cost.
    AddBatch(ctx context.Context, namespace string, ids []uint64, vecs [][]float32) error
    // MarkDelete tombstones an id. Returns ErrNotFound if the id was never added.
    MarkDelete(ctx context.Context, namespace string, id uint64) error
    // Search returns up to k nearest neighbours, nearest first, excluding tombstoned ids.
    Search(ctx context.Context, namespace string, query []float32, k int, efSearch int) ([]Neighbor, error)
    // Stats reports live/tombstoned counts and the configured capacity.
    Stats(ctx context.Context) (Stats, error)
    // Snapshot writes a loadable index image to dir. Used by checkpoint recovery (M3).
    Snapshot(ctx context.Context, dir string) error
    // Load replaces all in-memory state from a Snapshot directory.
    Load(ctx context.Context, dir string) error
    Close() error
}

type Neighbor struct { ID uint64; Distance float32 }
type Stats struct { Live, Tombstoned, Capacity uint64; Dim int }

var ErrNotFound = errors.New("index: id not found")
var ErrAtCapacity = errors.New("index: max_elements reached")
```

**Capacity note (frozen decision).** hnswlib's `max_elements` must be sized from the runbook's
**peak live set, plus tombstones that have not been reclaimed** — not from the final live count.
Exceeding it returns `ErrAtCapacity`; the shard must log and fail loudly, never silently drop.

## Contract 3 — config keys

**Contract version v1.5** (ADR-009 added `VS_CONSUMER_FETCH_MAX_BYTES`; ADR-002 changed the `VS_SIDECAR_ADDR` default; ADR-003 added `index.PartitionNamespace` and defined applied offsets; ADR-004 added `VS_ROUTER_PROBE`; ADR-008 added the optional `index.MultiSearcher` and `IndexSidecar.SearchMany`).

Every key is read via `internal/config` only. No `localhost`, no hardcoded IPs, no hardcoded
timeouts anywhere in the tree (PROJECT_PLAN §5 rules 1–2). `config.Dump()` feeds
`manifest.json.config`.

| Env key | Default | Used by | Meaning |
|---|---|---|---|
| `VS_PROFILE` | `single` | all | `single` \| `lan` \| `cloud`; recorded in the manifest |
| `VS_LOG_BROKERS` | `redpanda:9092` | M3 | Comma-separated broker list (service names) |
| `VS_LOG_TOPIC` | `vectors` | M3 | Topic name |
| `VS_PARTITIONS` | `64` | M2, M3 | P, the virtual partition count |
| `VS_SHARD_ID` | *(required)* | M4 | `shard-0` … `shard-N-1` |
| `VS_REPLICA_ID` | `0` | M3, M4 | `j` in consumer group `shard-{i}-r{j}` |
| `VS_SHARD_COUNT` | `4` | M2, M5 | N |
| `VS_REPLICATION_FACTOR` | `2` | M5, M6 | RF |
| `VS_PLACEMENT_MODE` | `hash` | M2, M5 | `hash` \| `centroid` |
| `VS_CENTROIDS_PATH` | `/data/centroids.bin` | M2 | k-means centroids; centroid mode only |
| `VS_INDEX_BACKEND` | `sidecar` | M1, M4 | `sidecar` \| `cgo` \| `fake` |
| `VS_SIDECAR_ADDR` | *(empty)* → `sidecar-{i}-r{j}:50100` | M1 | Per-shard sidecar service, derived from `VS_SHARD_ID`/`VS_REPLICA_ID` when empty (ADR-002) |
| `VS_INDEX_DIM` | `128` | M1 | Vector dimension |
| `VS_INDEX_METRIC` | `l2` | M1 | `l2` \| `ip` \| `cosine` |
| `VS_INDEX_M` | `16` | M1 | HNSW M |
| `VS_INDEX_EF_CONSTRUCTION` | `200` | M1 | HNSW efConstruction |
| `VS_INDEX_EF_SEARCH` | `64` | M1, M5 | Default efSearch; overridable per query |
| `VS_INDEX_MAX_ELEMENTS` | `1500000` | M1 | See the capacity note above |
| `VS_TAIL_BUFFER_ENABLED` | `false` | M3 | Week-2 check decides; default off |
| `VS_TAIL_BUFFER_MAX` | `10000` | M3 | Hard cap on buffered vectors |
| `VS_INSERT_BATCH_SIZE` | `100` | M3 | Vectors per `AddBatch` |
| `VS_CONSUMER_FETCH_MAX_BYTES` | `8388608` | M3 | Most bytes one log fetch returns, all partitions together; one fetch in flight (ADR-009) |
| `VS_CHECKPOINT_INTERVAL_SEC` | `300` | M3 | 0 disables checkpointing |
| `VS_CHECKPOINT_DIR` | `/data/checkpoints` | M3 | Snapshot location |
| `VS_SHARD_ADDR_TEMPLATE` | `shard-%d-r%d:50051` | M5 | How the router addresses shards |
| `VS_ROUTER_ADDR` | `router:50052` | M9 | Driver target |
| `VS_ROUTER_FANOUT_TIMEOUT_MS` | `500` | M5 | Per-shard deadline |
| `VS_ROUTER_MIN_COVERAGE` | `0.0` | M5 | Server-side floor; a request may raise it |
| `VS_ROUTER_PROBE` | `8` | M5 | Centroid mode: nearest partitions queried per search (ADR-004) |
| `VS_REPLICA_SELECT` | `offset_then_latency` | M5 | `offset_then_latency` \| `latency` \| `round_robin` |
| `VS_METRICS_ADDR` | `:9100` | all | Prometheus scrape address |
| `VS_LOG_LEVEL` | `info` | all | |

## Contract 4 — names

These strings appear in `deploy/compose.yaml` (M6), the router's address template (M5), the fault
backends (M10) and the consumer groups (M3). They are frozen here so all four agree.

| Thing | Pattern | Example |
|---|---|---|
| Shard service | `shard-{i}-r{j}` | `shard-0-r1` |
| Consumer group | `shard-{i}-r{j}` | `shard-0-r1` (same string, deliberately) |
| Router service | `router` | |
| Broker service | `redpanda` | |
| Sidecar service | `sidecar-{i}-r{j}` | `sidecar-0-r1` |
| Driver service | `driver` | |
| Log topic | `vectors` | |
| Checkpoint dir | `{VS_CHECKPOINT_DIR}/{shard}-r{j}/{offset}/` | |

## Contract 5 — log record format

Written by M3's producer, consumed by M3's consumer. Protobuf-encoded `LogRecord`, keyed by
`namespace|id` so a partition's records for one id stay ordered.

```protobuf
message LogRecord {
  enum Op { OP_UNSPECIFIED = 0; INSERT = 1; DELETE = 2; }
  Op op = 1; string namespace = 2; uint64 id = 3;
  repeated float values = 4;     // empty for DELETE
  int64 produced_unix_us = 5;    // producer clock; diagnostics only, never used for latency
  uint32 partition_hint = 6;     // what the producer computed; the consumer trusts Kafka, not this
}
```

**`produced_unix_us` is never used to compute a reported latency** — cross-host clock skew makes it
meaningless (PROJECT_PLAN §5 rule 3). All reported latency is driver-measured.

## Contract 6 — results schema

Lives in its own file because M8, M9 and M11 all depend on it verbatim:
**[`docs/results-schema.md`](../results-schema.md)**.

---

## Out of scope for M0

Any implementation: no sidecar, no consumer, no router logic, no compose file. M0 may create an
empty package with a doc comment and the interface, nothing more. The temptation to "just sketch"
an implementation here is how contract modules become 3000-line modules that block the team for a
week.
