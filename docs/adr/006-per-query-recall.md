# ADR-006 — Results schema: optional per-query `recall_at_10` in `latency.jsonl`

**Status:** Accepted · **Date:** 2026-10-22 · **Decider:** Claude, under the owner's delegation
**Changes:** `docs/results-schema.md`, `latency.jsonl` (one optional field).

## Context

The M9 brief requires F4 to "record per-query coverage and recall; the centroid mode's
**distribution** is the result, so do not aggregate away per-query detail". The schema records
coverage per query (`latency.jsonl`) but recall only per step (`steps.jsonl`), so the
distribution the prediction is about (bimodal for centroid, ≈ `y = x` for hash) could not be
plotted.

## Decision

`latency.jsonl` gains `recall_at_10` (float | null): the query's own recall@10 against the
step's ground truth, computed with the one recall definition (`eval/baselines/common.py`).

- **Optional.** Runs written before this ADR (the F1 baseline campaign) omit it and stay valid.
  Readers treat a missing field as null.
- **Null** when the query's ground truth is empty (nothing live), never 0 (rule 2).
- A query the router failed (`FAILED_PRECONDITION`, `UNAVAILABLE`) returned nothing, so its
  recall is 0.0 when its ground truth is non-empty: the client got no answer.

The step's `recall_at_10` stays the mean over queries with non-empty ground truth, so it equals
the mean of the per-query values.
