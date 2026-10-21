# M1 — Index adapter

**Tier 1 · depends on M0 · Track A · Weeks 1–2**

## Purpose

Give the Go services a working ANN index without writing one. Two implementations of
`internal/index.Index`: a Python `hnswlib` gRPC sidecar (the default, no build risk) and a cgo shim
(a capped spike). Go has no serious native ANN library, so this choice shapes the whole
architecture and must be settled in week 1.

## Owned paths

```
internal/index/sidecar/      # Go client implementing Index over gRPC
internal/index/cgo/          # the spike; build-tagged so it never breaks the default build
sidecar/                     # Python hnswlib gRPC server + Dockerfile
proto/vectorstore/v1/sidecar.proto   # exception: M1 owns this one proto file
docs/adr/001-ann-binding.md
```

## The interface you must satisfy (verbatim from M0)

```go
type Index interface {
    Add(ctx context.Context, namespace string, id uint64, vec []float32) error
    AddBatch(ctx context.Context, namespace string, ids []uint64, vecs [][]float32) error
    MarkDelete(ctx context.Context, namespace string, id uint64) error
    Search(ctx context.Context, namespace string, query []float32, k int, efSearch int) ([]Neighbor, error)
    Stats(ctx context.Context) (Stats, error)
    Snapshot(ctx context.Context, dir string) error
    Load(ctx context.Context, dir string) error
    Close() error
}
type Neighbor struct { ID uint64; Distance float32 }
type Stats struct { Live, Tombstoned, Capacity uint64; Dim int }
var ErrNotFound = errors.New("index: id not found")
var ErrAtCapacity = errors.New("index: max_elements reached")
```

Config keys you read (M0 contract 3): `VS_INDEX_BACKEND`, `VS_SIDECAR_ADDR`, `VS_INDEX_DIM`,
`VS_INDEX_METRIC`, `VS_INDEX_M`, `VS_INDEX_EF_CONSTRUCTION`, `VS_INDEX_EF_SEARCH`,
`VS_INDEX_MAX_ELEMENTS`.

## Build order

1. **Sidecar first.** `sidecar/server.py`: hnswlib behind gRPC, one process per shard, co-located
   (the sidecar is its own service `sidecar-{i}-r{j}`, on the same node as its shard; `VS_SIDECAR_ADDR`
   resolves to `sidecar-{i}-r{j}:50100` unless set explicitly — ADR-002). The Go client must retry
   connecting, since the two containers start in no fixed order.
   - `init_index` on startup from the env config; one `hnswlib.Index` per namespace.
   - `MarkDelete` → `mark_deleted`; `Add` of an existing id → `mark_deleted` then `add_items`.
   - `Snapshot`/`Load` → `save_index` / `load_index` per namespace plus a small JSON manifest of
     namespaces and the tombstone set.
2. **Batching matters more than it looks.** Per-vector RPC dominates insert cost; `AddBatch` must
   be a single RPC carrying up to `VS_INSERT_BATCH_SIZE` vectors.
3. **cgo spike, one person-day, hard deadline Tuesday night of week 1.** It proceeds *only* if it
   beats the sidecar on p99 search latency at 1M vectors. Keep it behind
   `//go:build cgo_hnsw` so an unfinished spike can never break `go build ./...`.
4. **Write ADR-001 either way**, including the benchmark numbers that decided it.

## `max_elements` — the trap

hnswlib cannot grow past `max_elements`, and `mark_deleted` does **not** free a slot until the id is
replaced. Size capacity from the **peak live set plus unreclaimed tombstones** across the whole
runbook, not from the final live count. Get the peak from M7's runbook stats, and assert it at
startup. Returning `ErrAtCapacity` mid-campaign after six hours is the expensive failure.

## How to test with no other module present

- `make sidecar-up` runs the Python server alone; the Go client talks to it via an explicit
  `VS_SIDECAR_ADDR` (any local address in tests).
- Load the 1M SIFT slice (M7's fetcher, or any local `.fvecs`) and check recall@10 against
  brute force on 1k queries — expect ≥ 0.95 at `ef_search=64`, `M=16`.
- Benchmark: `go test ./internal/index/... -bench=. -benchtime=30s`, reporting p50/p99 for
  `Search` and throughput for `AddBatch`.
- **No Redpanda, no router, no Docker Swarm needed.** If you find yourself needing them, the
  interface boundary has leaked.

## Done criteria

- [ ] Sidecar implementation passes the shared `Index` conformance suite (M0 provides the suite
      skeleton; `internal/index/fake` must pass it too).
- [ ] recall@10 ≥ 0.95 vs. brute force on a 1M slice, 1k queries.
- [ ] `Snapshot` then `Load` into a fresh process reproduces identical search results.
- [ ] Replace-an-existing-id path verified (insert, delete, re-insert same id, search finds the new
      vector and not the old).
- [ ] `ErrAtCapacity` returned, logged, and not swallowed when `max_elements` is hit.
- [ ] `docs/adr/001-ann-binding.md` committed with benchmark numbers and the decision.
- [ ] Default build (`go build ./...`, no cgo tag) succeeds whatever the spike's state.

## Out of scope

Log consumption (M3), anything about partitions or placement (M2 — this module knows nothing about
partitions), the shard gRPC service (M4), the tail buffer (M3). Do not implement an ANN algorithm:
PROJECT_PLAN §1 forbids it and it is not the contribution.
