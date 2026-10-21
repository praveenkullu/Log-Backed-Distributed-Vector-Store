# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project state

A two-person, nine-week course project (LTU MCS7033): a **log-backed distributed vector store**.
A durable append-only log (Redpanda) is the source of truth, and the sharded HNSW index is derived
state rebuilt by replaying the log. **M0 (contracts and scaffolding) is implemented:** `proto/`
plus committed stubs in `proto/gen/`, `internal/config`, `internal/index` (interface, `fake`,
`indextest` conformance suite), `internal/metrics` and the `Makefile`. No other module has started.
Go module path: `github.com/praveenkullu/vectorstore`.

Key documents:
- `docs/module-map.md`: **start here.** Dependency graph, path ownership table, fakes and execution order.
- `docs/modules/Mxx-*.md`: one self-contained brief per module (M0–M12). When working on a module, read its brief. You should not need any other file.
- `docs/modules/M00-contracts.md`: the frozen cross-module interfaces (gRPC services, the `index.Index` Go interface, `VS_*` config keys, service names and the log record format).
- `docs/results-schema.md`: the frozen `results/<run-id>/` format (manifest.json plus JSONL files) that the driver/baselines write and the plots read.
- `docs/predictions.md`: pre-registered hypotheses for figures F1–F6. Its outcome table is append-only.
- `PROJECT_PLAN.md`: the schedule (**§6a, the five-week re-baseline from 2026-10-21, overrides §6; F6 is cut**), experiments (F1–F6), deployment profiles and risks. `PROJECT_CONTEXT.md`: background, prior art and **rejected alternatives (§12): do not re-propose them.**

## Commands

`make proto`, `make check`, `make build` and `make test` work now. `up`, `down`, `preflight`,
`sidecar-up` and `demo` exist but fail with a message until M6/M1/M12 land.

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
