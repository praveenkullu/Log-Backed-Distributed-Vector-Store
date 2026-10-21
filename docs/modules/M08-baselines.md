# M8 — Baselines

**Tier 2 · depends on M7 · Track B · Week 2**

## Purpose

Two reference points that make F1 meaningful. Without them, "our recall is flat" is a claim about a
graph with one line on it.

- **`rebuild.py`** — periodic full rebuild. Produces the sawtooth our system is supposed to avoid.
- **`single_node.py`** — a single hnswlib index, incrementally updated, no distribution at all.
  This is the honest upper bound and it exists because the council found F1's flat-vs-sawtooth
  contrast **rigged by construction** without it.

The single-node baseline is the one that can embarrass us, which is exactly why it ships.

## Owned paths

```
eval/baselines/rebuild.py        # periodic rebuild, 2-3 rebuild intervals
eval/baselines/single_node.py    # flat incremental hnswlib
eval/baselines/common.py         # shared runbook execution + recall computation
```

## What you consume

From **M7** only: the vector files, the runbook JSONL, the per-step ground truth, and the fixed query
set. Formats are documented in `eval/runbooks/README.md`.

From **`docs/results-schema.md`**: you write the same `results/<run-id>/` layout as the real driver,
with `manifest.json.system` set to `baseline_rebuild` or `baseline_single_node`. This is what lets
M11 plot all three F1 lines with one script instead of three.

Minimum fields you must write: `manifest.json` (all mandatory fields), `steps.jsonl`
(`step`, `op`, `n`, `live_set`, `recall_at_10`, `wall_ms`; set `coverage = 1.0`,
`missing_partitions = []`, `shards_reachable = 1`, `placement_mode = "none"`), and `latency.jsonl`
(`step`, `query_idx`, `latency_us`; `shards_touched = 1`, `coverage = 1.0`, `degraded = false`).

## Why this module is strategically important

**It runs on any laptop.** No Docker, no cluster, no shared machine. Track B stays productive while
Track A owns the single development machine, and it gives F1's first real curve in week 2 — the
first evidence in the project that the premise is true.

It is also where `common.py`'s recall computation lives. Get it right once here; M9 reuses the same
function, so the system and the baselines are never measured by two different definitions of
recall@10. Import it from M9 rather than copying it.

## Implementation notes

- **Rebuild baseline:** execute the runbook, and every `interval` steps throw the index away and
  rebuild from the current live set. Use 2–3 different intervals so the sawtooth's dependence on
  rebuild frequency is visible. Count rebuild time in `wall_ms` — the cost is the point.
- **Single-node baseline:** one hnswlib index, `add_items` / `mark_deleted` as the runbook dictates,
  never rebuilt. Same `M`, `efConstruction` and `efSearch` as the system's shards
  (`VS_INDEX_*` defaults in `docs/modules/M00-contracts.md`), or the comparison is meaningless.
- **Same `max_elements` discipline as M1:** size from M7's peak-live-set-plus-tombstones.
- **Recall@10** is computed against M7's **per-step** ground truth, not a single static GT — the live
  set changes every step.
- **Report p50/p99/p999**, never a mean alone. Write raw samples; let M11 aggregate.
- **Three runs per point minimum**, with the spread shown.

## Expected result (pre-registered — see `docs/predictions.md`)

`single_node ≥ system ≫ rebuild (at trough)`. Single-node flat, rebuild sawtoothing, and if our
system is *more* than ~2 points below single-node, the fan-out/merge path is costing recall and that
is a finding rather than a disappointment.

## How to test with no other module present

Run both baselines end-to-end on a 100k slice: it takes minutes, exercises every code path, and
catches format mistakes before a 1M run wastes an evening. Validate the output directory against
`docs/results-schema.md` with the schema-check helper (M9 owns it; until it exists, check by eye
against the field tables).

## Done criteria

- [ ] Both baselines execute the full 1M runbook and write schema-valid `results/<run-id>/`.
- [ ] Early F1 sawtooth drawn from real data by the end of week 2 (the week-2 exit check).
- [ ] Rebuild baseline run at 2–3 intervals.
- [ ] Hyperparameters match the system's shard config, and that is asserted in code, not just
      intended.
- [ ] `common.py`'s recall function is the single definition, and M9 imports it.
- [ ] **One full runbook run is timed**, and the number is handed to the runtime budget
      (PROJECT_PLAN §7.3). Evaluation runtime is the project's highest risk; this measurement is how
      it stops being a guess.

## Out of scope

The distributed system (all of Track A), fault injection (M10), plotting (M11), and the dataset or
runbook themselves (M7).
