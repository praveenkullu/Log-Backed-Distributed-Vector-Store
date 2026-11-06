# Pre-registration — predicted results, written before any code exists

**Committed:** before the first line of implementation (PROJECT_PLAN §2.2, §14 step 1).
**Signed off by:** Claude (Opus 5.5), signing for Track A and Track B at the project owner's request · date 2026-10-21

**This file is append-only.** Predictions are never edited after commit. When a result contradicts
its prediction, the contradiction is the paper's finding — record it in the "Outcome" section at the
bottom, and leave the original prediction untouched. Editing a prediction after seeing data
destroys the only thing that makes this exercise worth an hour.

---

## F1 — Recall over runbook steps

**Prediction.** Our system holds a **flat** recall@10 curve across all runbook steps (variation
within ±1% band). The periodic-rebuild baseline shows the classic **sawtooth**: recall decays as
deletes and inserts accumulate, snapping back at each rebuild. Single-node hnswlib is **flat and at
or slightly above** our system's recall, because it pays no partitioning or merge penalty.

**Expected ordering:** `single_node ≥ system ≫ rebuild (at trough)`.

**Treat as:** demo — *unless* the gap between the system and single-node hnswlib is larger than
~2 points, which would mean fan-out/merge costs recall and is itself a finding.

**Would falsify it:** our curve sawtooths too (incremental HNSW degrades without rebuild), or the
sharded system beats single-node (would indicate a measurement error, not a win).

---

## F2 — Retrievability freshness

**Prediction.** We do not know the shape. We expect retrievability lag to grow with insert rate
(queueing) and with graph size (insert cost rises as the HNSW graph grows), but we cannot predict
whether the growth is linear, knee-shaped, or dominated by a constant broker term. Inclusion lag
stays small and roughly flat, because it is one offset comparison.

**Expected ordering:** `inclusion_lag ≪ retrievability_lag` at every point.

**Treat as:** **FINDING.** This is the row to spend effort on.

**Would falsify it:** retrievability lag flat in both variables (would mean the insert path is never
the bottleneck, and F2 collapses into a broker-latency measurement).

---

## F3 — Recovery time

**Prediction.** Full replay time ≈ `index_size ÷ insert_throughput` — a straight line through the
origin, since replay is just re-inserting everything. Checkpoint + tail ≈ `snapshot_load_time +
tail_replay_time`, i.e. a much shallower line with a non-zero intercept (the snapshot load).
The two lines **cross** at a small index size, below which full replay is actually cheaper.

**Treat as:** full replay = demo. **The crossover point is the finding** — it tells an operator when
checkpointing is worth its disk cost.

**Would falsify it:** no crossover in the measurable range, or full replay sub-linear (would suggest
batch-insert effects we have not modelled).

---

## F4 — Recall vs. fraction of shards reachable

**Prediction.** Hash placement: recall degrades as a **straight line**, ≈ `y = x`. Losing 25% of
shards loses ≈25% of the candidate pool uniformly, because hash scatters every neighbourhood across
all shards. Centroid placement: **bimodal and query-dependent** — a query whose neighbourhood lives
on a surviving shard keeps near-full recall; a query whose neighbourhood was on the lost shard drops
towards zero. The *mean* may look similar to hash while the *distribution* is completely different.

**Treat as:** hash = demo (predictable by construction). **The centroid curve, and the hash/centroid
contrast, are the finding.** Report the per-query distribution, not just the mean.

**Would falsify it:** centroid also degrades linearly (would mean our k-means clusters do not align
with query neighbourhoods — check the centroid fit before believing it).

---

## F5 — Fan-out cost

**Prediction.** At fixed total cores, p99 latency grows with shard count because each query waits on
the slowest of N responses (tail amplification), and QPS falls. Hash grows **faster** than centroid,
since hash touches all N shards per query while centroid touches few.

**Expected ordering:** `shards_touched(hash) = N`, `shards_touched(centroid) ≪ N`.

**Treat as:** partly a finding — the *magnitude* of the hash/centroid gap is unknown, the direction
is not.

**Caveat baked in:** on Profile S this measures fan-out cost at fixed total cores, not scaling.
Captions and abstract must say so.

**Would falsify it:** centroid p99 worse than hash (possible if centroid hotspotting concentrates
load on one shard — which would be a genuinely interesting result).

---

## F6 — Recall during a partition move *(stretch)*

**Prediction.** Recall dips while a partition is being replayed on its new owner — the window where
neither old nor new owner is authoritative — then recovers to the pre-move level. p99 rises during
the move from the extra replay load.

**Treat as:** **FINDING** (stretch; go/no-go at end of week 6).

**Would falsify it:** no measurable dip (would mean the handover is cleanly overlapped, which is a
good result and worth reporting as such).

---

## Effort allocation implied by the above

Spend effort on **F2, F3's crossover, F4's centroid curve, and F6**. F1 and the hash arms of F4/F5
are demos: build them, verify they match, do not over-invest.

---

## Outcome (filled in as results arrive — append only)

| Fig | Matched prediction? | What actually happened | Where reported |
|---|---|---|---|
| F1 | **Partly.** Flat system curve and rebuild sawtooth matched. Ordering **contradicted**: system > single-node at equal efSearch. | Profile S, 3 runs per series, efSearch 64: system (4×RF2, hash) recall@10 0.99997 (min step 0.9993); single-node 0.983 (min step 0.955); rebuild every 64/128/256 steps 0.828/0.717/0.321. The 1.7-pt gap is not a measurement error. A single-node efSearch sweep (3 runs/point) climbs to 0.9962/0.9991/0.9996/0.9996 at 128/256/512/1024, converging on the system. The gap is search effort: 64 per-partition graphs each searched at ef 64 (ADR-003, which anticipated it), bought with CPU and RPC latency (p50 8.6 ms vs 0.43 ms in-process). | `paper/figures/f1`, `paper/figures/f1-efsweep`; `docs/weekly-notes/2026-10-27-decisions.md` |
| F2 | | | |
| F3 | | | |
| F4 | | | |
| F5 | | | |
| F6 | | | |
