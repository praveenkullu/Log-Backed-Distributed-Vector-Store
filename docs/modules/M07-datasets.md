# M7 — Datasets, runbook, ground truth

**Tier 1 · depends on nothing · Track B · Weeks 1–2**

## Purpose

Produce the inputs every evaluation consumes: the dataset slice, the streaming runbook, and exact
ground truth. This module has **no dependency on M0 or any Go code** — it is pure Python over public
datasets, so it starts on day 1 in parallel with the contracts module, and it never blocks on
Track A.

It also defines the on-disk formats that M8 (baselines) and M9 (driver) both read. Those formats are
a contract: once M8 and M9 exist, changing a format breaks both.

## Owned paths

```
eval/datasets/fetch.py        # download + slice into a named volume
eval/datasets/stats.py        # peak live set, dim, cluster structure
eval/runbooks/                # adapted big-ann-benchmarks runbooks + the adapter script
eval/gt/compute.py            # FAISS IndexFlat exact ground truth
eval/gt/                      # generated GT files
```

## Reused, not written

- **big-ann-benchmarks**: the streaming runbook format, dataset fetchers, and GT tooling. Clone it
  and adapt; do not reimplement. The NeurIPS'23 streaming track exists precisely because the static
  case is solved, and its runbook is the single highest-value resource in the project.
- **FAISS `IndexFlat`** for exact ground truth. Never compute GT with an approximate index.

## Deliverables

1. **`fetch.py`** — fetch the dataset and cut the 1M slice. Idempotent, resumable, writes into a
   named Docker volume so all three profiles find data the same way. Record a sha256 per file.
2. **Runbook adapted to 1M.** The runbook is a sequence of interleaved `insert` / `delete` /
   `search` steps. Emit it as a stable file with a sha256 — `manifest.json.runbook` records
   `{path, sha256, steps}`, so a runbook edited mid-campaign is detectable.
3. **`stats.py`** — and this one matters more than it looks: report the **peak live set across all
   steps, plus unreclaimed tombstones**. M1 sizes hnswlib's `max_elements` from this number. Size it
   from the final live count instead and a campaign dies at hour six with `ErrAtCapacity`.
   Also report: dim, metric, number of natural clusters (expected: 64, matching
   `VS_PARTITIONS`), and the per-step insert/delete counts.
4. **Ground truth.** Exact k=10 neighbours **per search step**, since the live set changes between
   steps — GT computed once against the full dataset is wrong for a streaming runbook, and wrong in
   a direction that flatters us. Start GT for larger slices in week 1 as a **background job**; it is
   slow and it is on the critical path for the week 7–8 campaigns.
5. **The 64-cluster sample** that M2 fits its k-means centroids on. Centroid placement needs the
   runbook's natural clusters to line up with the 64 partitions.

## On-disk formats (the contract with M8 and M9)

Document these in `eval/runbooks/README.md` and keep them stable:

- **Vectors:** `.fvecs` / `.u8bin` as big-ann-benchmarks defines them. Do not invent a format.
- **Runbook:** one JSON object per line — `{"step": int, "op": "insert"|"delete"|"search",
  "ids": [...]}` (or an id range for large steps). Explicit and greppable beats compact.
- **Ground truth:** one file per search step, `gt/step-<NNNN>.ibin`, holding the exact top-10 ids per
  query, with a sibling `.json` recording the live-set size it was computed against.
- **Query set:** fixed across all runs, so recall is comparable between configurations.

## Dataset rule (do not break this)

**Use the 1M slice for all development and for every week 2–6 figure.** Larger slices only in the
week 7–8 campaigns. Developing against 10M burns the shared machine and the schedule.

## How to test with no other module present

Everything here runs on any laptop with Python — no Docker, no Go, no cluster. That is the point:
Track B is never blocked by Track A owning the shared machine.

- Verify GT by brute force on a 10k subset and compare against FAISS output.
- Verify the runbook replays to a consistent live set: simulate insert/delete bookkeeping in a
  dict and check the live count matches `stats.py` at every step.
- Verify idempotence: `fetch.py` run twice downloads nothing the second time and produces identical
  sha256s.

## Done criteria

- [ ] 1M slice fetched, sliced, sha256-recorded, idempotent.
- [ ] Runbook adapted to 1M, with a sha256 and a step count.
- [ ] `stats.py` reports **peak live set + tombstones**, and that number is handed to M1 and written
      into `docs/weekly-notes/`.
- [ ] Exact GT per search step for the 1M slice; larger-slice GT running in the background.
- [ ] Formats documented in `eval/runbooks/README.md`.
- [ ] GT independently verified against brute force on a subset.
- [ ] The k-means sample for M2's centroids is produced and committed (or stored in the volume).

## Out of scope

Running any experiment (M9), the baselines themselves (M8), plotting (M11), and anything about
gRPC, Go or the cluster.
