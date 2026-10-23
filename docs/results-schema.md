# Results schema (frozen contract)

**Owned by:** M0. **Written by:** M9 (driver), M8 (baselines). **Read by:** M11 (plots).
**Changing this file requires an ADR.** Neither the writer nor the reader may add a field here
without one; a field that is not in this document does not exist.

Every experiment run — system, baseline, or smoke test — writes exactly one directory:

```
results/<run-id>/
├── manifest.json        # what was run, on what hardware   (always)
├── steps.jsonl          # per-runbook-step records          (F1, F4)
├── latency.jsonl        # per-query latency samples         (F1, F4, F5)
├── freshness.jsonl      # per-probe retrievability records  (F2)
├── recovery.jsonl       # per-sample recovery progress      (F3)
├── events.jsonl         # fault injections, partition moves (F3, F4, F6)
└── driver.log           # free-form; never parsed by plots
```

A run writes only the files its figure needs. `manifest.json` is mandatory.

## run-id

`<figure>-<profile>-<UTC yyyymmddThhmmssZ>-<short-git-sha>`, e.g. `f1-single-20261006T091500Z-a1b2c3d`.
Lowercase, no spaces. The driver prints it on stdout as the last line so scripts can capture it.

## manifest.json

| Field | Type | Meaning |
|---|---|---|
| `run_id` | string | Matches the directory name |
| `figure` | string | `f1`…`f6`, or `smoke`, or `capacity` |
| `profile` | string | `single` \| `lan` \| `cloud` |
| `system` | string | `system` \| `baseline_rebuild` \| `baseline_single_node` |
| `started_utc` | RFC3339 string | Driver clock |
| `finished_utc` | RFC3339 string | Driver clock; absent if the run aborted |
| `git_sha` | string | Full SHA of the repo at launch |
| `git_dirty` | bool | True if the worktree had uncommitted changes |
| `dataset` | object | `{name, slice_size, dim, metric}` e.g. `{"name":"sift","slice_size":1000000,"dim":128,"metric":"l2"}` |
| `runbook` | object | `{path, sha256, steps}` |
| `config` | object | Flat map of every resolved config key → value (see `docs/modules/M00-contracts.md`) |
| `topology` | object | `{shards, replication_factor, partitions, placement_mode}` |
| `hosts` | array | One entry per host: `{hostname, role, cores, ram_bytes, disk_type, kernel, docker_version}` |
| `network` | object \| null | Profile L/C only: `{rtt_p50_ms, rtt_p99_ms, iperf3_mbps, link}` |
| `notes` | string | Free text; never parsed |

`role` is one of `broker`, `router`, `shard`, `driver`. A single-host run lists one entry with
`role: "all"`.

**Figure captions are built from `profile` + `hosts` + `topology`.** This is why `hosts` is
mandatory: a figure whose caption cannot name its hardware is not publishable (PROJECT_PLAN §7.2).

## steps.jsonl — one record per runbook step

| Field | Type | Meaning |
|---|---|---|
| `step` | int | Runbook step index, 0-based |
| `op` | string | `insert` \| `delete` \| `search` |
| `n` | int | Vectors inserted/deleted, or queries issued |
| `live_set` | int | Vectors live after this step |
| `recall_at_10` | float \| null | Null on non-search steps |
| `coverage` | float | 1.0 when all shards answered |
| `missing_partitions` | array of int | Empty when coverage is 1.0 |
| `wall_ms` | float | Driver-measured duration of the step |
| `shards_reachable` | int | For F4 sweeps |
| `placement_mode` | string | `hash` \| `centroid` \| `none` (baselines only, ADR-005); repeated per step so a plot never needs the manifest |

A search step skipped by the runtime levers is written with `n = 0` and `recall_at_10 = null`
(ADR-005).

## latency.jsonl — one record per query

| Field | Type | Meaning |
|---|---|---|
| `step` | int | Owning runbook step |
| `query_idx` | int | Index within the step |
| `latency_us` | int | **Measured at the driver**, never by comparing host clocks |
| `shards_touched` | int | For F5 fan-out cost |
| `coverage` | float | Per-query coverage |
| `degraded` | bool | True if the response was degraded |
| `recall_at_10` | float \| null | *Optional (ADR-006).* This query's recall@10; null when its ground truth is empty. Missing in older runs = null |

Percentiles (p50/p99/p999) are computed by the plot scripts from this file. The driver never
pre-aggregates; raw samples are the contract.

## freshness.jsonl — one record per retrievability probe (F2)

| Field | Type | Meaning |
|---|---|---|
| `probe_idx` | int | Sequential |
| `write_offset` | int | Log offset returned by the producer |
| `t_write_us` | int | Driver monotonic clock at write |
| `t_inclusion_us` | int \| null | When `applied_offset >= write_offset` was first observed |
| `t_retrievable_us` | int \| null | When the vector first appeared in its own top-k |
| `inclusion_lag_us` | int \| null | `t_inclusion_us - t_write_us` |
| `retrievability_lag_us` | int \| null | `t_retrievable_us - t_write_us` |
| `timed_out` | bool | Probe gave up; lags are null |
| `insert_rate` | float | Background insert rate during the probe, vectors/s |
| `graph_size` | int | Live set at probe time |
| `tail_buffer` | bool | Whether the tail buffer was enabled |

All timestamps come from **one clock, the driver's** (PROJECT_PLAN §5 rule 3).

## recovery.jsonl — recovery progress samples (F3)

| Field | Type | Meaning |
|---|---|---|
| `t_us` | int | Driver monotonic, relative to recovery start |
| `mode` | string | `full_replay` \| `checkpoint_tail` |
| `index_size` | int | Target index size |
| `applied_offset` | int | Recovering replica's applied offset |
| `target_offset` | int | Offset it must reach |
| `recall_at_10` | float \| null | Sampled; null between samples |
| `caught_up` | bool | First true record marks catch-up time |
| `recall_target_met` | bool | First true record marks time-to-target-recall |

## events.jsonl — anything the harness did to the system

| Field | Type | Meaning |
|---|---|---|
| `t_us` | int | Driver monotonic |
| `kind` | string | `kill` \| `restart` \| `pause` \| `partition` \| `delay` \| `move_partition` \| `note` |
| `target` | string | Service name, or `a<->b` for a partition |
| `params` | object | Always has `action`, the M10 method that emitted it (ADR-007); otherwise backend-specific, e.g. `{"ms": 50}` or `{"partition": 17, "from": "shard-0", "to": "shard-3"}` |
| `backend` | string | `docker_local` \| `docker_swarm` \| `netem` \| `noop` (ADR-007: `noop` is a harness test, never a reported fault) |

M10 emits these; M11 draws them as annotations on F3, F4 and F6.

## Rules for writers and readers

1. **JSONL, one object per line, UTF-8, no trailing comma, newline-terminated.** A partial last
   line is tolerated by readers (a killed run is still partly usable).
2. **Null means "not measured", never zero.** A plot must distinguish "recall 0" from "no search".
3. **Durations are integers in microseconds** (`_us`) except `wall_ms`. No floats-as-seconds.
4. **Every file is self-describing enough to plot alone.** That is why `placement_mode` and
   `coverage` repeat per record rather than living only in the manifest.
5. **Plots never mutate `results/`.** They read and write to `paper/figures/`.
6. **A synthetic results tree lives at `eval/plots/testdata/`** so M11 can be built and tested
   before any real run exists.
