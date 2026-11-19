# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project state

A two-person, nine-week course project (LTU MCS7033): a **log-backed distributed vector store**.
A durable append-only log (Redpanda) is the source of truth, and the sharded HNSW index is derived
state rebuilt by replaying the log.

**Status (2026-11-19), five-week schedule in PROJECT_PLAN §6a, due ~2026-11-25:**
- Done and tested with fakes: M0 contracts, M1 sidecar (`sidecar/`, `internal/index/sidecar`),
  M2 placement, M3 consumer + `cmd/producer`, M4 `cmd/shard`, M5 `cmd/router` + `cmd/admin`,
  M7 data (SIFT1M in `data/sift1m/`, runbook, GT `gt-q1000`), M8 baselines, M9 driver
  (`eval/driver.py`; f1/f5/smoke runbook, f2 probes, f3 recovery, f4 coverage sweep; tested
  against `fakerouter.py`), M10 faults (`eval/faults/`: noop, docker_local, docker_swarm, netem;
  docker_local + netem also verified on real throwaway containers).
- M6 Profile S runs end to end (2026-10-23): `make images`, `make up PROFILE=single`, smoke and a
  full F1 run (`T_run` = 117 min, recall 1.0, p50/p99 8.8/23.6 ms; PROJECT_PLAN §7.3). Queue
  depth stayed 0, so the tail buffer is dropped and F2 is end-to-end lag. M10's last criterion
  was verified on the real stack with `scripts/fault-check.py` (kill one replica → coverage 1.0;
  kill both → 0.75, recall 0.999 against covered-partition GT). Not yet done for M6: Swarm
  (Profile L), `capacity.sh`, `preflight.sh`, cloud.
- `driver.py --figure f3/f4` with `docker_local` needs the Docker socket inside the driver
  container: approved 2026-11-05, campaign-only via `-f deploy/profiles/single/faults.yaml`
  (never in the default stack). F1 recall decision: single-node `--ef-search` sweep control,
  drawn as `f1-efsweep` (docs/weekly-notes/2026-10-27-decisions.md).
- M11 plots done (2026-10-27): `eval/plots/` f1–f5 + `validate.py` + `all.py` (`make figures`),
  synthetic tree `eval/plots/testdata/` (regenerate with `make_testdata.py`), tests in
  `eval/tests/test_m11.py`. No f6.py (F6 cut).
- **F1 done (2026-11-06):** 3 system runs (recall 0.99997) + baselines + single-node ef sweep
  (`f1-efsweep`: 0.983 → 0.9996 at ef 512), drawn in `paper/figures/`; outcome row filled in
  `docs/predictions.md` (system > single-node is search effort, ADR-003). Week-2 ±1% exit check:
  passed (owner, 2026-11-06).
- **F2, F3, F4 done (2026-11-07):** drawn in `paper/figures/`, outcome rows in `docs/predictions.md`,
  paper sections written. Week-3 exit check passed. Driver fixes from the data (all tested):
  F2 inclusion polls only partition owners; F2 fails if the background inserter runs out of ids;
  F3 recall sampled in a thread, stamped on completion, `--recovery-queries 100`. F2 grid: 100k
  (0/1k/4k/8k) + 300k (0/1k/4k; 8k saturates past ~370k). F3 sizes 25k/100k/400k/990k.
- **F5 done (2026-11-07):** 24 runs, drawn, outcome row filled (contradicted: latency falls with N up
  to 4 under per-container CPU caps; centroid 2–2.5× faster at recall 0.951). All five figures and
  every paper section are written; `check-abstract.sh` passes; refs verified; `make check` green and `make demo` passes on the real
  stack (2026-11-07, ~25 s). Next, week 4/5 (reproduce.sh done, see week 4 below):
  paper polish on Overleaf, code freeze and release tag.
- **Week 4 (2026-11-08 to 11-19), docs/weekly-notes/2026-11-11.md:** M6 `capacity.sh`/`preflight.sh`
  done; ADR-009 (bounded fetch, then `MaxConcurrentFetches(2)` amendment) fixed the 1-shard OOM.
  `reproduce.sh --profile single` ran end to end; **every figure in `paper/figures/` now comes
  from it** (be8b949 for F1/F2/F4/F5, e0cfa3e `--only f3`), all manifests clean. Paper, README
  and predictions synced to those CSVs (F3 crossover ≈16.4k; F5 N = 8 reported as noisy).
  Next: code freeze, final `make check`/`make demo`, release tag, Overleaf compile.
- **M12 drafted (2026-11-06):** README v1, `paper/main.tex` + `refs.bib` (LaTeX; no TeX on this
  laptop, compile on Overleaf), `paper/check-abstract.sh`, `scripts/demo.sh`, `scripts/reproduce.sh`.
  reproduce.sh ran end to end (week 4). Weekly notes exist for weeks 1–4.
  `cloud_vm` backend only if Profile C is used.
- ADRs 001–009 in `docs/adr/` amend the contracts (contract v1.5). ADR-006 adds optional
  per-query recall to `latency.jsonl`; ADR-007 adds the `noop` event backend and `params.action`;
  ADR-008 adds `IndexSidecar.SearchMany` and the optional `index.MultiSearcher`, which cut
  router p50 from 11 to 3.4 ms; ADR-009 adds `VS_CONSUMER_FETCH_MAX_BYTES` (bounded log fetch).
- F1 baseline campaign is in `results/` (git-ignored): single-node recall 0.983; rebuild
  every 64/128/256 steps 0.828/0.717/0.321. Baseline T_run ≈ 14 min, system T_run ≈ 117 min.
- Workflow: finish one module, commit, then stop for the user to compact.

Go module path: `github.com/praveenkullu/vectorstore`. Python tooling lives in `.venv`
(`make sidecar-deps`, `pip install -r eval/requirements.txt`).

Key documents:
- `docs/module-map.md`: **start here.** Dependency graph, path ownership table, fakes and execution order.
- `docs/modules/Mxx-*.md`: one self-contained brief per module (M0–M12). When working on a module, read its brief. You should not need any other file.
- `docs/modules/M00-contracts.md`: the frozen cross-module interfaces (gRPC services, the `index.Index` Go interface, `VS_*` config keys, service names and the log record format).
- `docs/results-schema.md`: the frozen `results/<run-id>/` format (manifest.json plus JSONL files) that the driver/baselines write and the plots read.
- `docs/predictions.md`: pre-registered hypotheses for figures F1–F6. Its outcome table is append-only.
- `PROJECT_PLAN.md`: the schedule (**§6a, the five-week re-baseline from 2026-10-21, overrides §6; F6 is cut**), experiments (F1–F6), deployment profiles and risks. `PROJECT_CONTEXT.md`: background, prior art and **rejected alternatives (§12): do not re-propose them.**

## Commands

`make check` (proto-check, build, race tests, sidecar and eval pytest) is the PR gate. `make images`,
`make render`/`up`/`down` need Docker; `preflight` and `demo` fail with a message until M6/M12 land.

```
make proto                 # regenerate Go + Python stubs from proto/vectorstore/v1/
make up PROFILE=single     # bring up the full stack (single|lan|cloud); make down to tear down
make check                 # integration test on Profile S; must be green before any PR
make preflight             # required on every node before lan/cloud campaigns
make sidecar-up            # run the Python hnswlib sidecar alone (M1 dev)
make demo                  # ingest → kill a shard → show coverage → recover
go build ./... && go vet ./...
go test ./internal/<pkg>/... -run <TestName>   # single Go test
scripts/reproduce.sh --profile <p>             # regenerate every figure from a clean clone
```

## Architecture

- **Go services** (`cmd/shard`, `cmd/router`, `cmd/producer`, `cmd/admin`) plus `internal/` packages: config, index, placement, consumer, tailbuf, merge and metrics.
- **Python sidecar** (`sidecar/`): an hnswlib gRPC server co-located with each shard. This is the default index binding (`VS_INDEX_BACKEND=sidecar`), with cgo as the alternative. **Do not build an index**: the contribution is the distributed layer.
- **Data path:** the producer writes protobuf `LogRecord`s, keyed by `namespace|id`, to topic `vectors` across 64 virtual partitions. Each shard replica (`shard-{i}-r{j}`, using the same string as its consumer group) consumes its owned partitions, applies them via `index.Index.AddBatch`, and checkpoints with `Snapshot`/`Load`. Recovery is checkpoint plus log-tail replay.
- **Query path:** the router fans out to shards based on a versioned placement map (`hash` or `centroid` mode), then k-way merges the top-k. It reports `coverage`, `missing_partitions` and `degraded` instead of failing. It honours `min_offset` (freshness floor) and `min_coverage`.
- **Evaluation harness** (`eval/`, Python): datasets/runbooks/ground truth (BigANN streaming runbooks, FAISS exact GT), baselines, `driver.py`, fault injection (`kill/restart/partition/delay` backends) and plots `f1.py`…`f6.py`. **Recall and all reported latency are computed client-side in the harness.** Never compute them from cross-host clocks (`produced_unix_us` is diagnostics only).
- **Deployment:** one `deploy/compose.yaml` (Compose Spec) runs under `docker compose` (Profile S) or `docker stack deploy` on Swarm (Profiles L/C). Profile differences live only in `deploy/profiles/<name>/`.

## Rules (ADR-000 and PROJECT_PLAN §5; enforced in review)

1. **Contract-first.** Every RPC, config key and results field you use must already exist in `M00-contracts.md` or `results-schema.md`. Changing `proto/`, the config keys or the results schema requires a new ADR in `docs/adr/` and a version bump. Never change them inline in a feature module.
2. **Path ownership.** A module edits only the paths it owns (see the ownership table in `docs/module-map.md`). Touching a path you do not own is a contract change. `results/` is generated output and is never hand-edited.
3. **Fakes, not the cluster.** A module's tests must pass without the rest of the system running. Use the listed fakes (e.g. `internal/index/fake`, `cmd/router/internal/fakeshard`, `eval/driverlib/fakerouter.py`, `eval/plots/testdata/`).
4. **Profile-agnostic code.** No `localhost` or hardcoded IPs, since services use Docker service names. Every timeout, batch size and limit comes from `internal/config` (`VS_*` env). Compose must not use `container_name`, must not use `cpuset`, and must not rely on `depends_on` ordering (services retry instead).
5. Every experiment script takes `--profile` and records it in `manifest.json`. Latency is always reported as p50/p99/p999, with at least 3 runs per point.
6. hnswlib `max_elements` is sized from the peak live set plus unreclaimed tombstones. `ErrAtCapacity` must fail loudly and never silently drop vectors.
