# M2 — Placement

**Tier 1 · depends on M0 · Track A · Weeks 3–4**

## Purpose

Decide which of the 64 virtual partitions a vector belongs to, in two modes, and maintain the
versioned partition→shard map. This module is the source of contribution (a) — the hash vs. centroid
trade-off that F4 and F5 measure — so its correctness is load-bearing for two figures.

**Centroid mode is must-ship**, not a stretch goal (PROJECT_PLAN §3 item 2). Shipping only hash
means F4 reduces to a straight line everyone could have predicted, and the project loses its
finding.

## Owned paths

```
internal/placement/
├── placement.go      # Placer interface + mode selection
├── hash.go           # hash(namespace, id) mod P
├── centroid.go       # nearest_centroid(v)
├── kmeans.go         # fit 64 centroids on a sample (or load a fitted set)
├── pmap.go           # versioned PlacementMap: partition -> shard
└── *_test.go
```

## Why this module is the easiest to work on cold

**It performs no I/O and talks to nothing.** No gRPC, no Kafka, no index, no filesystem beyond
reading a centroids file. Pure functions plus one small data structure. It is fully testable with
`go test ./internal/placement/...` and nothing else running.

## Interface to provide

```go
type Placer interface {
    // Partition returns the virtual partition for a vector. Hash mode ignores vec;
    // centroid mode ignores namespace and id.
    Partition(namespace string, id uint64, vec []float32) uint32
    Mode() string            // "hash" | "centroid"
    NumPartitions() uint32   // P, from VS_PARTITIONS
}

type PlacementMap struct {
    Version   uint32
    Mode      string
    ByPartition map[uint32]string   // partition -> "shard-0"
    Centroids [][]float32           // centroid mode only; index == partition
}

func (m *PlacementMap) ShardFor(partition uint32) (string, bool)
func (m *PlacementMap) PartitionsFor(shard string) []uint32
// WithMove returns a copy with one partition reassigned and Version+1. Never mutates in place.
func (m *PlacementMap) WithMove(partition uint32, toShard string) *PlacementMap
```

This maps onto M0's `PlacementMap` protobuf message (`version`, `mode`, `partition_to_shard`,
`centroids`); provide `ToProto`/`FromProto` so M5 and M4 never hand-roll the conversion.

Config keys you read: `VS_PARTITIONS` (default 64), `VS_PLACEMENT_MODE` (`hash` | `centroid`),
`VS_CENTROIDS_PATH`, `VS_SHARD_COUNT`.

## Mode specifics

**Hash.** `partition = hash(namespace + "|" + id) mod P`. Use a stable, explicitly-chosen hash
(xxhash or FNV-1a) — **not** Go's `maphash`, whose seed varies per process and would scatter the
same id to different partitions on different shards. Write that reason in a comment; it is a
one-line bug that costs a day.

**Centroid.** `partition = argmin_i distance(v, centroid_i)`, with exactly **64 clusters so the
runbook's 64 natural clusters line up with the 64 partitions** (PROJECT_PLAN §4.2). Fit k-means on a
sample of the dataset offline, persist the centroids, and load them at startup — never fit at
runtime, or two shards will disagree about what partition a vector belongs to. The metric must match
`VS_INDEX_METRIC`.

**Expect centroid mode to hotspot.** One partition taking most of the inserts while the runbook
feeds in one cluster at a time is a *result for F4/F5*, not a bug (PROJECT_PLAN §11). Do not
"fix" it by falling back to hash. If hotspotting stalls the runbook, cap the per-partition insert
rate and record that you did.

## Tests (this is where the module earns its keep)

- **Determinism:** same inputs → same partition, across processes and across runs. Run the hash
  twice in separate `go test` invocations and compare.
- **Balance (hash):** 1M synthetic ids spread over 64 partitions within ±5% of uniform.
- **Imbalance (centroid) is expected:** assert only that every vector lands in `[0, P)` and that the
  assignment matches brute-force nearest-centroid on a sample. Do **not** assert balance.
- **Map versioning:** `WithMove` increments the version, leaves the original untouched, and changes
  exactly one entry. Property test: any sequence of moves yields a map whose partitions still cover
  `[0, P)` exactly once.
- **Round-trip:** `ToProto` → `FromProto` is identity, centroids included.

## Done criteria

- [ ] Both modes implemented, selected by `VS_PLACEMENT_MODE`, passing the same test suite.
- [ ] Centroids loadable from a file produced by an offline k-means fit (the fit script may live
      here or consume M7's sample — either way it is offline).
- [ ] Hash uses a stable seed-free hash, with a comment explaining why.
- [ ] `WithMove` is copy-on-write with monotonic versions (F6 depends on this).
- [ ] `go test ./internal/placement/... -race` green with nothing else running.

## Out of scope

Pushing the map to shards (M5 does that via `SetPlacementMap`), actually moving data (M3 replay +
M5 admin), searching (M1), and the F4/F5 experiments themselves (M9/M11).
