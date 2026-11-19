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
| F2 | **Partly.** Lag rises with insert rate and with graph size, with a knee: matched, and the shape is a finding. Ordering `inclusion ≪ retrievability` **contradicted** at low load. | Profile S, 4×RF2 hash, 6 runs (graph 100k: rates 0/1k/4k/8k per s; 300k: 0/1k/4k), 50 probes per rate, 0 of 1,050 probes timed out. Median across runs, 0/1k/4k/8k per s: retrievability p50 20/80/63/184 ms (not monotone between 1k and 4k: the 4k runs spread 21–103 ms), p99 106/145/197/921 ms. At 8k/s, p50 climbs with graph size: 139/463/581 ms at ~170k/268k/340k live vectors; at 0/s it is flat (19 → 21 ms). Past ~370k live vectors 8k/s is beyond sustained throughput: lag grew without bound (1 s → 25 s) and the inserter exhausted SIFT1M, so that series was dropped (aborted run kept as evidence; reported as text, not a point). Inclusion (applied offset passes the write) came out **later** than retrievability at low load (p50 33 vs 20 ms at 0/s): the consumer advances a partition's applied offset only after the whole multi-partition fetch is applied, so the offset is a conservative visibility signal that trails real searchability by about one fetch-apply. Under load the order flips (8k/s: retrievability p50 184 ms vs inclusion 107 ms). | `paper/figures/f2`; `docs/weekly-notes/2026-11-04.md` |
| F3 | **Yes.** Full replay ≈ linear in size; checkpoint + tail flat with an intercept; the lines cross at a small size. | Profile S, 4×RF2 hash, 3 runs per point, `--fault stop` of shard-0-r1 + sidecar, 10k-vector tail written while down. Catch-up (median) for the victim's 8.75k/27.5k/102.5k/250k vectors: full replay 5.2/13.6/68.4/204.4 s (≈0.8 s per 1k vectors, slightly super-linear: insert cost grows with the graph); checkpoint + tail 5.6/7.0/9.1/4.8 s, i.e. size-independent (snapshot load is fast; the fixed 10k tail and the container restart dominate). Least-squares lines cross at ≈18.9k vectors; below that the two modes are within noise (both ~4–9 s). Recall ≥ 0.9 follows catch-up within one recall sample. A first campaign was discarded: inline 1,000-query recall samples stalled offset sampling for ~200 s and were stamped at their start (fixed: threaded, completion-stamped, 100 queries). | `paper/figures/f3` |
| F4 | **Yes.** Hash degrades ≈ y = x with a narrow per-query spread; centroid is bimodal per query with a similar mean. | Profile S, 4×RF2, 1M vectors, every replica of each lost shard killed (seeded order), 3 runs per mode, 1,000 queries per step. Mean recall at 4/3/2/1 shards reachable: hash 1.000/0.750/0.502/0.251; centroid 0.981/0.713/0.443/0.247. Share of queries with recall < 0.1 at 1/4 reachable: hash 5%, centroid 46%; at 1/2: 0.4% vs 26%. Centroid queries mostly keep near-full recall or lose nearly all of it, so the means agree while the distributions do not. Coverage reported by the router equals the fraction reachable in every query. | `paper/figures/f4` |
| F5 | **No** for the shape: p99 fell with N instead of growing, QPS rose to N = 4. **Direction of the gap matched:** centroid cheaper than hash at every N, `shards_touched(centroid)` < N (5.5 of 8). | Profile S, N shards × RF2 (N = 1/2/4/8), 64 partitions, F1 runbook searching every 4th search step, 1,000 queries per step, one sequential client, 3 runs per point. Hash QPS 56/86/97/91, p50 13.7/9.3/8.4/9.1 ms, p99 35.9/25.3/22.1/21.2 ms; centroid QPS 114/123/124/127, p50 4.1/3.6/3.6/3.8 ms, p99 18.2/15.1/14.2/13.9 ms, shards touched 1/2.0/3.8/5.5. Likely cause (not isolated): per-container CPU caps, so more shards = more parallel sidecar CPU per query until the host's 8 threads are oversubscribed; the fan-out penalty shows only at N = 8 for hash (QPS −6%, p50 +0.7 ms, run spread p99 21–31 ms). Centroid's speed costs recall: 0.951 at probe 8 vs hash 0.99997 at every N. One sequential client: tail amplification under concurrent load untested. The pilot hash N = 8 run (older image, before the queue) was set aside and rerun; it was slower still (61 QPS). One hash N = 1 run's first search step had coverage 0 (router not yet connected at start-up), reported as degraded and kept. | `paper/figures/f5` |
| F6 | | | |
| F3 (re-run 2026-11-18) | **Yes**, unchanged. The figure is now drawn from this run (bounded log fetch, ADR-009 and its amendment). | Same setup. `reproduce.sh` on ADR-009 with one fetch in flight measured full replay about 20% slower (251 s at 250k). With two fetches in flight (697bd28) the full replay medians are 5.8/13.9/70.9/215.5 s (≈0.85 s per 1k vectors); checkpoint + tail is 8.9/5.0/5.4/6.4 s, still size-independent. Least-squares lines cross at ≈16.4k vectors. The checkpoint line is flat noise, so the crossover is only accurate to a few thousand vectors (18.9k unbounded, 19.7k with one fetch). | `paper/figures/f3` |
| F1, F2, F4, F5 (re-run 2026-11-08 to 11-10) | **Unchanged** for F1, F2, F4: same verdicts as the rows above. **F5: unchanged at N ≤ 4; N = 8 is noisy.** The figures are now drawn from this run (`reproduce.sh` on ADR-009, be8b949). | Same setups, 3 runs per point. F1: system recall 0.99997 (min step 0.9998), p50/p99/p999 8.3/22.0/26.6 ms; single-node 0.983; rebuild 0.828/0.717/0.321. F2: retrievability p50 20/84/66/183 ms at 0/1k/4k/8k per s, p99 113/139/216/726 ms; at 8k/s 120/297/560 ms at ~170k/268k/339k live vectors; inclusion p50 31 vs retrievability 20 ms at 0/s, 100 vs 183 ms at 8k/s. F4: identical to three decimals. F5: hash QPS 56/87/98/67, p50 13.5/9.1/8.3/10.8 ms, p99 34.8/24.9/22.0/33.2 ms; centroid QPS 109/119/118/101, p50 4.0/3.5/3.6/5.7 ms; N ≤ 4 within 5% of the first campaign. At N = 8 hash fell from 91 to 67 QPS (runs 59–93: one run near N = 4, two much slower) and centroid p50 rose 3.8 → 5.7 ms. Attributed to CPU contention (8 shards × RF 2 plus sidecars on 8 threads), not isolated; the paper reports N = 8 as noisy. | `paper/figures/f1`, `f1-efsweep`, `f2`, `f4`, `f5` |
