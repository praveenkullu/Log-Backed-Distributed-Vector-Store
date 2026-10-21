# M3 — Log consumer, replay, checkpoints, producer

**Tier 1 · depends on M0 · Track A · Week 2 (recovery paths land week 5)**

## Purpose

Turn the log into index state. This is the module that makes the project a distributed *data store*
rather than an index benchmark: the log is the source of truth, the index is derived state, and
recovery is replay. It owns offset tracking, full replay, checkpoint + tail replay (F3), and the
conditional tail buffer (F2).

## Owned paths

```
internal/consumer/
├── consumer.go      # franz-go consumer group, one per shard replica
├── apply.go         # LogRecord -> Index calls, batched
├── offsets.go       # per-partition applied-offset tracking
├── replay.go        # full replay + checkpoint-and-tail replay
├── checkpoint.go    # periodic Index.Snapshot + offset manifest
├── fake/            # in-memory log, for tests without a broker
└── *_test.go
internal/tailbuf/    # conditional; see the week-2 gate below
cmd/producer/        # writes a runbook or dataset into the topic
```

## Contracts you consume (verbatim from M0)

```go
// You call this and nothing else on the index side. Use the fake in tests.
type Index interface {
    AddBatch(ctx context.Context, namespace string, ids []uint64, vecs [][]float32) error
    MarkDelete(ctx context.Context, namespace string, id uint64) error
    Search(ctx context.Context, namespace string, query []float32, k int, efSearch int) ([]Neighbor, error)
    Stats(ctx context.Context) (Stats, error)
    Snapshot(ctx context.Context, dir string) error
    Load(ctx context.Context, dir string) error
    Close() error
    // Add(...) also exists; prefer AddBatch.
}
```

```protobuf
message LogRecord {
  enum Op { OP_UNSPECIFIED = 0; INSERT = 1; DELETE = 2; }
  Op op = 1; string namespace = 2; uint64 id = 3;
  repeated float values = 4;     // empty for DELETE
  int64 produced_unix_us = 5;    // diagnostics ONLY
  uint32 partition_hint = 6;     // trust Kafka's partition, not this
}
```

Config keys: `VS_LOG_BROKERS`, `VS_LOG_TOPIC`, `VS_PARTITIONS`, `VS_SHARD_ID`, `VS_REPLICA_ID`,
`VS_INSERT_BATCH_SIZE`, `VS_CHECKPOINT_INTERVAL_SEC`, `VS_CHECKPOINT_DIR`,
`VS_TAIL_BUFFER_ENABLED`, `VS_TAIL_BUFFER_MAX`.

Names (frozen): consumer group is `shard-{i}-r{j}` — the same string as the service name.
Checkpoints go to `{VS_CHECKPOINT_DIR}/{shard}-r{j}/{offset}/`.

## Design points that are already decided

- **Replicas are independent state machines fed by the log.** Each replica has its own consumer
  group and there is **no protocol between replicas** (PROJECT_PLAN §4.3). Do not invent one. Adding
  a replica is a config change — that is the whole point, and it is why replication is a week-3
  config task rather than a protocol task.
- **Offsets are tracked per partition**, and the shard reports both the per-partition map and the
  minimum (`AppliedOffsetResponse`). The router's freshness floor (`min_offset`) needs the minimum.
- **Writes are serialised on one goroutine per index.** `Index` implementations are not required to
  be concurrency-safe for Add+Search.
- **Deletes are `MarkDelete` + replace** — hnswlib has no update. A re-inserted id must reuse its
  slot, or capacity leaks.
- **`produced_unix_us` is never used for a reported latency.** Cross-host clock skew makes it
  meaningless; all reported latency is driver-measured (PROJECT_PLAN §5 rule 3).

## The tail buffer is conditional — do not build it unprompted

The tail buffer answers queries from a brute-force scan over vectors consumed but not yet inserted,
to bound retrievability lag. It only earns its complexity if the queue actually fills.

**Week-2 gate (PROJECT_PLAN §4.4, §6):**
1. Instrument queue depth — vectors consumed but not yet applied — under the runbook's real insert
   rate, and report it as `tail_buffer_depth` in `AppliedOffsetResponse` plus a Prometheus gauge.
2. If **p99 depth ≥ ~10 vectors**, build `internal/tailbuf` behind `VS_TAIL_BUFFER_ENABLED`.
3. If **p99 depth < ~10**, **do not build it.** Tell Track B, and F2 becomes an end-to-end lag
   breakdown instead: producer → broker → consumer → insert → retrievable.

Either outcome is a result. Write which one happened into `docs/weekly-notes/`.

## Recovery paths (F3)

Both must work and be selectable, because F3's finding is where they cross:

- **Full replay:** reset the consumer group to offset 0, re-apply everything. Expected cost
  ≈ `index_size ÷ insert_throughput`.
- **Checkpoint + tail:** `Index.Load` the newest snapshot, then consume from the offsets recorded in
  that snapshot's manifest. Expected cost ≈ `snapshot_load + tail_replay`.

A checkpoint is only valid if the snapshot and its offset manifest are written atomically — write to
a temp dir, fsync, then rename. A torn checkpoint that loads but has the wrong offsets produces
silent data loss, which is the single worst bug available in this module.

## How to test with no other module present

- `internal/consumer/fake` gives an in-memory log: no broker needed for apply/offset/replay logic.
- `internal/index/fake` (from M0) gives an exact brute-force index: no sidecar needed.
- For real-broker tests, a single Redpanda container is enough (`--smp 1 --memory 1G
  --overprovisioned`). No router, no shards, no Swarm.

## Done criteria

- [ ] A record produced to the topic is applied to the index and visible to `Search` (the week-1
      round-trip check).
- [ ] Applied offsets are correct per partition after a restart — no gaps, no double-apply.
- [ ] Full replay from offset 0 reproduces an index with identical search results.
- [ ] Checkpoint + tail replay reaches the same state, verified by comparing search results and
      applied offsets against a peer replica (PROJECT_PLAN §13: offsets equal, recall within 1%).
- [ ] Atomic checkpoint: killing the process mid-snapshot never leaves a loadable-but-wrong
      checkpoint. Test by killing between write and rename.
- [ ] Insert, delete, re-insert of the same id leaves exactly one live vector and no leaked capacity.
- [ ] Week-2 queue-depth measurement recorded, and the tail-buffer decision written down.
- [ ] `go test ./internal/consumer/... -race` green with no broker running (fakes).

## Out of scope

The shard gRPC service (M4 — it wires you up), partition assignment logic (M2), the index itself
(M1), executing the move of a partition between shards (M5 drives it; you provide the replay),
and the F2/F3 experiments (M9/M11).

## Amendment (ADR-003, 2026-10-21)

Each (namespace, partition) pair is its own HNSW graph: write and search the index namespace
`index.PartitionNamespace(ns, p)` (`"ns#p"`). An applied offset is the *next* offset to apply, so
a record at offset `o` is searchable once the partition's applied offset is `> o`; to read your own
write, send `min_offset = o + 1`.
