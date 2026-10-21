# M9 — Driver & results

**Tier 2 · depends on M0, M7 · Track B · Weeks 2–4**

## Purpose

The experiment runner. Executes the runbook against the router, measures everything, and writes
`results/<run-id>/`. Every figure in the paper traces back to this module's output, so its
measurement discipline is the project's measurement discipline.

## Owned paths

```
eval/driver.py                   # CLI entry point
eval/driverlib/
├── runner.py                    # runbook execution loop
├── recall.py                    # imports M8's common.py recall function — ONE definition only
├── freshness.py                 # F2 retrievability probes
├── recovery.py                  # F3 sampling loop
├── manifest.py                  # manifest.json assembly + hardware introspection
├── writers.py                   # JSONL writers + a schema validator
└── fakerouter.py                # in-process fake Router — YOUR MAIN TEST TOOL
```

## The service you call (verbatim from M0)

```protobuf
service Router {
  rpc Search (SearchRequest) returns (SearchResponse);
  rpc Health (HealthRequest) returns (HealthResponse);
}
message SearchRequest {
  string namespace = 1; repeated float query = 2; uint32 k = 3;
  uint64 min_offset = 4; float min_coverage = 5; uint32 ef_search = 6;
}
message SearchResponse {
  repeated Neighbor neighbors = 1;      // {id, distance, partition}
  float coverage = 2;
  repeated uint32 missing_partitions = 3;
  bool degraded = 4;
  uint32 shards_touched = 5;
  uint32 placement_map_version = 6;
}
service Admin {
  rpc GetPlacementMap (GetPlacementMapRequest) returns (PlacementMap);
  rpc MovePartition   (MovePartitionRequest)   returns (MovePartitionResponse);
  rpc ClusterStatus   (ClusterStatusRequest)   returns (ClusterStatusResponse);
}
```

Router errors: `FAILED_PRECONDITION` = `min_coverage` not met (record it, do not crash the run);
`UNAVAILABLE` = no replica fresh enough.

For writes you produce `LogRecord`s to the topic (M0 contract 5) via `cmd/producer` or a Python
Kafka client. The producer returns the **log offset**, which F2 needs as `write_offset`.

Config: `VS_ROUTER_ADDR`, `VS_LOG_BROKERS`, `VS_LOG_TOPIC`, `VS_PROFILE`. CLI: `--profile`
(required, recorded in the manifest), `--figure`, `--runbook`, `--slice`, `--runs`, `--out`.

## Output contract

`docs/results-schema.md`, in full, verbatim. You are its primary writer; M11 is its reader. A field
not in that document does not exist — adding one requires an ADR.

Your `writers.py` must include a **schema validator** that M8 and M11 also use. Validate at the end
of every run and fail loudly. Discovering in week 8 that a field was misspelled for six weeks is the
expensive version of this bug.

## Measurement rules (non-negotiable)

1. **All latency is measured at the driver.** Never subtract timestamps taken on different hosts;
   on Profiles L and C the clock skew exceeds the thing being measured (PROJECT_PLAN §5 rule 3).
   `LogRecord.produced_unix_us` is diagnostics only.
2. **Write raw samples, never pre-aggregated percentiles.** M11 computes p50/p99/p999. Pre-aggregating
   destroys the ability to re-slice later, and p999 needs the raw tail.
3. **Three runs minimum per point**, spread shown in the figure.
4. **Recall against M7's per-step ground truth**, using M8's `common.py` function. Two definitions of
   recall in one project is a reviewer's first question.
5. **Every run records its profile and hardware** in the manifest. A figure that cannot name its
   hardware is not publishable.
6. **Use a fixed query set** across runs so numbers are comparable.

## Per-figure responsibilities

- **F1** — execute the runbook, recall + latency per search step → `steps.jsonl`, `latency.jsonl`.
- **F2** — the retrievability probe, and the module's most interesting code: write a vector, record
  `write_offset` and `t_write_us`, then **poll with that same vector as the query until its own id
  appears in the top-k**. That moment is `t_retrievable_us`. Separately poll `AppliedOffset` for
  `t_inclusion_us`. Sweep insert rate and graph size; run with the tail buffer on and off if M3
  built it. Probe timeouts must be recorded as `timed_out`, not dropped — dropping them biases the
  lag distribution low, which is the flattering direction.
- **F3** — trigger a failure via M10, then sample `applied_offset` and recall until catch-up →
  `recovery.jsonl`. Run both `full_replay` and `checkpoint_tail`. The crossover is the finding.
- **F4** — sweep the number of reachable shards (via M10), in **both** placement modes. Record
  per-query coverage and recall; the centroid mode's **distribution** is the result, so do not
  aggregate away per-query detail.
- **F5** — fan-out cost at fixed total cores, shard count 1/2/4/8, both modes. `shards_touched`
  comes straight from the response.
- **F6** — call `MovePartition`, query throughout, record the dip.

## How to test with no other module present

**`eval/driverlib/fakerouter.py` is this module's unblocking mechanism.** An in-process fake Router
that returns canned neighbours with configurable coverage, latency and error injection. With it the
entire driver — runner loop, recall, freshness probe, manifest assembly, JSONL writers, schema
validator — is testable in week 2, long before M5 exists.

Also: run the driver against **M8's baselines** as a second non-system target. That exercises the
runbook loop and recall path on real data with no cluster at all.

## Done criteria

- [ ] `driver.py --profile single --figure f1` runs end-to-end against the fake router and writes a
      schema-valid results directory.
- [ ] Schema validator catches a deliberately corrupted output.
- [ ] Recall matches M8's independent computation on the same data — assert it in a test.
- [ ] F2 probe correctly reports a known lag injected by the fake router.
- [ ] Manifest captures hardware (cores, RAM, disk, kernel, docker version) and network baseline
      on L/C.
- [ ] Driver survives router errors (`FAILED_PRECONDITION`, `UNAVAILABLE`) and records them.
- [ ] Interrupted run leaves a usable partial results directory (JSONL, line-buffered, flushed).
- [ ] **One full runbook run is timed on the active profile** and `T_run` is written into
      PROJECT_PLAN §7.3 (week-2 exit check). If the budget
      `Σ(configs × runs × T_run) ≤ 60% of the campaign window` fails, apply the fixed levers in
      order: search every *m*-th step → 1k query subset for intermediate steps → fewer rounds.

## Out of scope

Plotting (M11), fault-injection backends (M10 — you call its interface), the dataset and GT (M7),
the baselines (M8), and anything in Go.

## Amendment (ADR-003, 2026-10-21)

Each (namespace, partition) pair is its own HNSW graph: write and search the index namespace
`index.PartitionNamespace(ns, p)` (`"ns#p"`). An applied offset is the *next* offset to apply, so
a record at offset `o` is searchable once the partition's applied offset is `> o`; to read your own
write, send `min_offset = o + 1`.
