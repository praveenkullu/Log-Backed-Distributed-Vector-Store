# ADR-001 — Go ↔ hnswlib binding: the Python sidecar

**Status:** Accepted · **Date:** 2026-10-21 · **Decider:** Claude, under the owner's delegation

## Context

Go has no mature ANN library, so the shard reaches hnswlib either through a Python gRPC sidecar
(no build risk) or a cgo shim (one person-day spike, adopted only if it beats the sidecar on
p99 search latency at 1M vectors). The schedule was re-baselined to five weeks on 2026-10-21
(PROJECT_PLAN §6a).

## Decision

**Use the sidecar.** The cgo spike was not run: the five-week schedule has no room for a day
whose best outcome is a latency improvement inside every configuration equally. The sidecar adds
the same constant to every system configuration, so it does not change any comparison the
figures make (hash vs. centroid, full replay vs. checkpoint + tail, shard counts). The paper
states the sidecar hop in its implementation section, and that the system's absolute latencies
include it.

`VS_INDEX_BACKEND=cgo` stays in the contract and fails at startup with a pointer to this ADR.

## Benchmark (sidecar, before the decision)

`go test ./internal/index/sidecar -run '^$' -bench . -benchtime 5000x -sidecar.n 1000000`:
1M random uniform 128-d float32 vectors, one graph, M = 16, efConstruction = 200, efSearch = 64,
k = 10, AddBatch of 100, one Go client, gRPC over loopback. Host: Intel Core i5-10210U (4 cores, 8 threads, laptop), 15 GiB RAM,
shared with other test runs during the measurement.

| Metric | Value |
|---|---|
| Search p50 | 815 µs |
| Search p99 | 4,024 µs |
| Insert throughput | 1,541 vectors/s |

At 100k vectors: p50 471 µs, p99 880 µs. Uniform random vectors are a hard case for HNSW
(high intrinsic dimension); SIFT should be faster and will be re-measured in week 2.

## Consequences

- **Insert throughput sets the cost of full replay** (F3): about 11 minutes for 1M vectors at
  this rate. With one graph per partition (ADR-003), the consumer's batches are split across
  partitions, so batches are smaller than `VS_INSERT_BATCH_SIZE`. Raise `VS_INSERT_BATCH_SIZE`
  in the profile if replay is too slow; it is a config change, not a code change.
- The sidecar holds the index in memory. If it restarts, the shard gets `ErrSidecarReset`,
  exits and recovers (M1, M3).
- Snapshot directories must be on a volume both containers mount at the same path (M6).
