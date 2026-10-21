# ADR-005 — Results schema: `placement_mode = "none"` for baselines; skipped searches

**Status:** Accepted · **Date:** 2026-10-21 · **Decider:** Claude, under the owner's delegation
**Changes:** `docs/results-schema.md`, `steps.jsonl` (two clarifications, no new field).

1. The M8 brief tells baselines to write `placement_mode = "none"`, but the schema allowed only
   `hash | centroid`. `"none"` is now allowed, and only baselines use it.
2. The runtime levers (PROJECT_PLAN §7.3) search only every m-th search step. A skipped search
   step is still written, with `n = 0` and `recall_at_10 = null`, so step numbering stays
   continuous and "not measured" is never confused with recall 0 (rule 2).
