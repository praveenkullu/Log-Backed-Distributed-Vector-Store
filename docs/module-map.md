# Module map — the index

**Start here.** Pick your module, read its brief in `docs/modules/`, and read nothing else.
Each brief is self-contained by design (ADR-000 rule 5).

Why the project is split this way: `docs/adr/000-module-decomposition.md`.
What the project is: `PROJECT_PLAN.md` (you should not need it to implement a module).

---

## Dependency graph

Tier 0 blocks everything. Tier 1 modules are mutually independent — they can be worked on in
parallel, in any order, by anyone.

```
 Tier 0                        ┌─────────────┐
                               │ M0 contracts│   proto · Index iface · config keys · results schema
                               └──────┬──────┘
          ┌───────────┬───────────┬───┴───────┬───────────┬───────────┬───────────┐
 Tier 1   ▼           ▼           ▼           ▼           ▼           ▼           ▼
       M1 index   M2 placement  M3 consumer  M6 deploy  M7 datasets  M10 faults  M11 plots
          │           │  │         │            │          │   │                   ▲
          └─────┬─────┘  │         │            │          │   │                   │
 Tier 2         ▼        │         │            │          ▼   ▼                   │
            M4 shard ◀───┴─────────┘            │     M8 baselines   M9 driver ────┘
                │         M5 router ◀────────────┘                        │
                │              │                                         │
 Tier 3         └──────────────┴──── integration · campaigns ────────────┘
                                            │
 Tier 4                                     ▼
                                   M12 paper · README · demo
```

M7 has no dependency on M0 at all — it is pure Python over public datasets, so it can start on
day 1 alongside M0.

---

## Ownership table

A path appears in exactly one row. If you need to touch a path you do not own, that is a contract
change: open an ADR (ADR-000 rule 4).

| ID | Module | Owned paths | Depends on | Track | Weeks |
|---|---|---|---|---|---|
| **M0** | [Contracts & scaffolding](modules/M00-contracts.md) | `proto/` (incl. generated `proto/gen/`, except `sidecar.proto`), `internal/config/`, `internal/index/iface.go`, `internal/index/partition.go`, `internal/index/fake/`, `internal/index/indextest/`, `internal/metrics/`, `Makefile`, `go.mod`, `docs/results-schema.md`, `docs/predictions.md`, `docs/modules/`, `docs/adr/` | — | Both | 1 |
| **M1** | [Index adapter](modules/M01-index-adapter.md) | `internal/index/*` (impls), `sidecar/` | M0 | A | 1–2 |
| **M2** | [Placement](modules/M02-placement.md) | `internal/placement/` | M0 | A | 3–4 |
| **M3** | [Log consumer](modules/M03-consumer.md) | `internal/consumer/`, `internal/tailbuf/`, `cmd/producer/` | M0 | A | 2 |
| **M4** | [Shard service](modules/M04-shard.md) | `cmd/shard/` | M0, M1, M2, M3 | A | 2–3 |
| **M5** | [Router & merge](modules/M05-router.md) | `cmd/router/`, `cmd/admin/`, `internal/merge/` | M0, M2 | A | 3, 6 |
| **M6** | [Deployment & profiles](modules/M06-deploy.md) | `deploy/`, `infra/cloud/`, `scripts/capacity.sh`, `scripts/preflight.sh` | M0 (names only) | A | 1, 7 |
| **M7** | [Datasets, runbook, GT](modules/M07-datasets.md) | `eval/datasets/`, `eval/runbooks/`, `eval/gt/` | — | B | 1–2 |
| **M8** | [Baselines](modules/M08-baselines.md) | `eval/baselines/` | M7 | B | 2 |
| **M9** | [Driver & results](modules/M09-driver.md) | `eval/driver.py`, `eval/driverlib/` | M0, M7 | B | 2–4 |
| **M10** | [Fault injection](modules/M10-faults.md) | `eval/faults/` | M6 (names only) | B | 5 |
| **M11** | [Plots](modules/M11-plots.md) | `eval/plots/`, `paper/figures/` | M0 (results schema) | B | 2–8 |
| **M12** | [Paper, README, demo](modules/M12-paper.md) | `paper/` (except `figures/`), `README.md`, `scripts/reproduce.sh`, `scripts/demo.sh`, `docs/weekly-notes/` | M11 | Both | 3–9 |

`results/` is written by M8/M9 and read by M11; it is generated output, owned by nobody and never
hand-edited.

---

## The fakes (what makes a module startable cold)

| Module | Dependency it fakes | Fake lives at |
|---|---|---|
| M3 | `index.Index` | `internal/index/fake/fake.go` (M0 provides) |
| M4 | Redpanda | single-broker container from `deploy/compose.yaml`; or `internal/consumer/fake` |
| M5 | Shard service | `cmd/router/internal/fakeshard/` (in-process gRPC server) |
| M9 | Router service | `eval/driverlib/fakerouter.py` |
| M10 | Running cluster | `eval/faults/noop.py` — records intent, touches nothing |
| M11 | Real runs | `eval/plots/testdata/` — synthetic `results/` tree |
| M12 | Real figures | placeholder PDFs from M11's synthetic data |

---

## Execution order

1. **M0 alone** (day 1–3, both people, reviewed by both). M7 may start in parallel.
2. **Parallel wave** — Track A: M1 → M3 → M4, with M6 alongside. Track B: M7 → M8, plus M11 on
   synthetic data.
3. **Weeks 3–4:** M2 and M5; M9 against the fake router, then the real one.
4. **Week 5:** M10. **Week 6:** coverage/`min_coverage` in M5; must-ship complete; F6 go/no-go.
5. **Weeks 7–8:** campaigns. **M12** runs continuously from week 3 and dominates week 9.

Week-by-week exit checks are unchanged from `PROJECT_PLAN.md` §6.

---

## Before you open a PR

- You changed only paths your module owns.
- Every RPC, config key and results field you used exists in `docs/modules/M00-contracts.md` or
  `docs/results-schema.md`. If not, you need an ADR first.
- Your module's own tests pass **without the rest of the cluster running**.
- `make check` is green (integration test on Profile S).
