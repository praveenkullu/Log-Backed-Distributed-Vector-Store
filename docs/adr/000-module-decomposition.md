# ADR-000 — Contract-first module decomposition

**Status:** Accepted · **Date:** 2026-10-05 · **Deciders:** both team members

## Context

The system spans five technology boundaries: Go services, a Python hnswlib sidecar, a Python
evaluation harness, Docker Compose/Swarm deployment, and the paper. Two people over nine weeks
cannot hold all of it in their heads simultaneously, and much of the implementation will be done
by agents or by whichever teammate is free — frequently working on one part with no live knowledge
of the others.

The specific failure mode we are designing against: someone working on the query router invents a
shard RPC that does not exist; someone working on the plots invents a results field the driver never
writes; someone working on the driver assumes recall is computed server-side when it is computed in
the harness. Each invented interface compiles, looks plausible, and costs a debugging session to
find. The cost is highest exactly when the schedule is tightest (weeks 7–8 campaigns).

## Decision

Decompose the project into **13 modules (M0–M12)** with disjoint path ownership, and freeze all
cross-module interfaces in a single blocking module (M0) before any other module starts.

Five rules govern the decomposition:

1. **Contracts are frozen before any module starts.** Protobuf service definitions, the
   `internal/index.Index` Go interface, the config key table, service names and the results/manifest
   schema all live in M0. No other module begins until M0 is merged.
2. **One module = one owned path set.** A module never edits files outside its own list. Needing a
   change elsewhere makes it a contract change (rule 4).
3. **Every module ships with fakes for its dependencies.** The router is developed against a fake
   shard server; the driver against a fake router; the plots against a synthetic `results/` tree.
   No module ever needs the real cluster to make progress.
4. **Contract changes are explicit.** Any change to `proto/`, the config keys or
   `docs/results-schema.md` requires its own ADR and a version bump. It is never done inline inside
   a feature module.
5. **Each brief is self-contained.** `docs/modules/Mxx-*.md` restates every interface the module
   consumes *verbatim* rather than cross-referencing `PROJECT_PLAN.md`. An agent reading one brief
   needs no other file.

## Consequences

**Good.** Work parallelises: after M0, seven modules are mutually independent. Track B is never
blocked by Track A's progress or by access to the shared machine, because the dataset, baseline,
driver and plot modules test against fakes and synthetic data. A cold start costs one brief, not
the whole plan. Contract drift becomes visible as a rejected ADR rather than as a silent runtime
mismatch.

**Costs.** M0 is a hard serial dependency on days 1–3 — if it is wrong, every module inherits the
error. It must therefore be reviewed by both people, not one. Writing and maintaining fakes is real
work that produces no figure. Restating interfaces in each brief duplicates text, which can drift
from `proto/`; rule 4 (ADR per contract change) is what keeps that drift detectable, and the
`make check` contract-closure test is what catches it mechanically.

**Rejected alternative.** Coarser decomposition (~6 modules: contracts, data plane, query plane,
deployment, evaluation, writing). Fewer handoffs and less brief-writing, but each module carries
enough context that the cold-start problem — the thing we are actually solving — returns.

## Relationship to PROJECT_PLAN.md

This ADR changes **who owns what**, not the schedule, scope, or experiments. The module map is a
view over the repository layout in PROJECT_PLAN §12; week-by-week exit checks remain as §6 defines
them. See `docs/module-map.md` for the map itself.
