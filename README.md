# vectorstore: a log-backed distributed vector store

**Search stays accurate while data changes and machines fail.**

![F1: recall@10 over 1,280 streaming steps. The system stays flat; periodic rebuilds saw-tooth.](paper/figures/f1.png)

*F1, Profile S (one laptop, 4 shards × RF 2, hash placement, SIFT1M under the NeurIPS'23
streaming runbook, 3 runs per series).* Under 999,847 inserts and 908,588 deletes, recall@10
stays at **0.99997**. An index rebuilt every 64/128/256 steps averages 0.83/0.72/0.32, because
everything written since the last rebuild is invisible to it.

## Getting started

### Prerequisites

- Linux (or macOS) with **Docker Engine and Docker Compose v2**. The Docker daemon must be
  running (`sudo systemctl start docker`) and your user must be able to run `docker` without sudo.
- **Python 3** with `venv`, and a **C++ compiler** (hnswlib is built from source).
- `curl`, `make` and `git`.
- **Go 1.26** only for `make check` or running services outside Docker; the images build Go
  themselves.
- About 4 cores, 8 GB of RAM and 2 GB of free disk (SIFT1M with its derived files is ~1 GB).

### 1. Clone

```
git clone https://github.com/praveenkullu/Log-Backed-Distributed-Vector-Store.git
cd Log-Backed-Distributed-Vector-Store
```

### 2. Python environment

```
make sidecar-deps                              # creates .venv with hnswlib and gRPC
.venv/bin/pip install -r eval/requirements.txt # numpy, scipy, faiss for the dataset tools
```

### 3. Dataset (SIFT1M)

`data/` is not committed. Download SIFT1M and build the clustered runbook:

```
.venv/bin/python eval/datasets/fetch.py --out data/sift1m
.venv/bin/python eval/runbooks/make_runbook.py --base data/sift1m/base.fbin --out data/sift1m
```

That is all the demo needs. The experiments also need exact ground truth:

```
.venv/bin/python eval/gt/compute.py --data data/sift1m --queries 1000 --out data/sift1m/gt-q1000
```

File formats are described in `eval/runbooks/README.md`.

### 4. Build the images

```
make images      # vectorstore/go, vectorstore/sidecar, vectorstore/driver
```

### 5. Run the demo

```
make demo
```

It replaces any running stack, takes about two minutes, and ends with `CRITERION PASS`. On a
slow machine use `DEMO_VECTORS=20000 make demo`.

### 6. Next steps

```
make check                 # tests with fakes; no cluster needed
make up PROFILE=single     # leave the full stack running (make down PROFILE=single to stop)
```

## The demo (about two minutes)

The demo:
1. Ingests 50k vectors into the log.
2. Kills one replica: coverage stays at 1.0.
3. Kills both replicas of `shard-0`: the query still answers, reporting `coverage 0.75`,
   `16 missing_partitions` and `degraded`, and recall matches exact search over what is left.
4. Restarts them: they replay the log, and coverage and recall come back.

## How it works

```
 producer ──▶ Redpanda topic "vectors" (64 partitions) ◀── source of truth
                 │ each replica is its own consumer group
     ┌───────────┼─────────────┬──────────────┐
     ▼           ▼             ▼              ▼
  shard-0-r0  shard-0-r1 ...  shard-3-r0  shard-3-r1   ◀── derived state: one HNSW graph per partition
  (+ hnswlib sidecar each; checkpoint = snapshot + applied offsets)
     ▲           ▲             ▲              ▲
     └───────────┴──── fan-out │ k-way merge ─┘
                         router  ──▶ neighbours + coverage, missing_partitions, degraded
```

The interesting decisions:

- **The log is the database; the index is a materialized view.** Replication, recovery and the
  freshness clock all come from log offsets. There is no consensus protocol, because none is
  needed: two replicas that have applied the same offsets hold the same index.
- **Replicas are independent log consumers.** They never talk to each other. A failed replica
  loads its last checkpoint and replays the tail (F3 measures when that beats full replay).
- **Hash vs. centroid placement over virtual partitions.**
  - Hash spreads every neighbourhood across all shards, so every query fans out.
  - Centroid placement (64 k-means centroids, fitted offline) sends a query to the shards
    holding its 8 nearest partitions.
  - The two fail very differently (F4).
- **Degraded results are a contract, not an accident.** The router never silently returns
  partial results:
  - It reports `coverage`, `missing_partitions` and `degraded`.
  - A client that needs full results sets `min_coverage`, and the router then fails loudly with
    `FAILED_PRECONDITION`.
- **Two freshness definitions.**
  - *Inclusion*: the replica has applied the write's offset.
  - *Retrievability*: a search with the vector itself returns it.
  - F2 measures the gap between the two.
- **The index is not the contribution.** hnswlib runs unmodified in a sidecar (ADR-001), and the
  contribution is the layer around it.

Go services (`cmd/`, `internal/`), a Python hnswlib sidecar (`sidecar/`), and a Python evaluation
harness (`eval/`). Design records are in `docs/adr/`; the frozen interfaces are in
`docs/modules/M00-contracts.md`.

## Running it

```
make check                       # unit/race tests with fakes, no cluster needed
make up PROFILE=single           # Redpanda + 4 shards x RF2 + router on one host (docker compose)
make down PROFILE=single
scripts/reproduce.sh --profile single [--only f1|f2|f3|f4|f5]   # every figure from a clean clone
make figures                     # redraw paper/figures/ from results/
```

`scripts/reproduce.sh` fetches SIFT1M, builds the runbook and the ground truth, runs the
baselines and every campaign on a fresh cluster per run, and then draws the figures. On a
4-core laptop the whole set takes about 40 h. The same Compose file runs on a Docker Swarm
(`make up PROFILE=lan`), but every result below is from one host.

## Results

All results are from Profile S: an Intel i5-10210U laptop (4 cores / 8 threads, 15 GiB),
running every service as a CPU-limited container. That makes them **N simulated nodes on one
host**. Each prediction was written in `docs/predictions.md` before its data existed; the outcome
table there also lists the predictions that were wrong.

| Figure | Result |
|---|---|
| F1: recall under streaming updates | Flat at 0.99997 (p50/p99/p999 8.3/22.0/26.6 ms); rebuild saw-tooths to 0.32–0.83. The system beat single-node hnswlib (0.983), the opposite of the prediction. An efSearch sweep shows why: 64 small graphs at ef 64 is more search effort than one big graph, and single-node reaches 0.9996 at ef 512 (`f1-efsweep`). |
| F2: retrievability freshness | Retrievability p50 20 ms at rest, 183 ms (p99 726 ms) at 8k inserts/s, with a knee once ingest exceeds sustained throughput (~370k vectors at 8k/s). Surprise: at low load a vector is searchable *before* its applied offset moves, because offsets advance per fetch, so offsets are a conservative freshness clock. |
| F3: recovery time | Checkpoint + log-tail replay: 5–9 s at every size. Full replay: linear, 216 s for a 250k-vector replica. The lines cross near 16k vectors. |
| F4: recall vs. shards reachable | Same mean recall for both placements (0.25 with 1 of 4 shards), very different distributions: hash loses evenly (y = x); centroid leaves 46% of queries with recall < 0.1. The router's `coverage` matched the fraction reachable in every query. |
| F5: fan-out cost at fixed cores | Contradicted the prediction: with one sequential client, adding shards *lowered* latency up to N = 4 (hash p99 34.8 → 22.0 ms), because each container is CPU-capped and fan-out buys parallelism; the cost shows only at N = 8, once the host's cores are oversubscribed, and that point is noisy (hash 59–93 QPS across runs). Centroid has 2–3× lower p50 than hash at every N, at recall 0.951 vs 0.99997 (probe 8): a trade-off, not a free win. |

The paper is in `paper/main.tex`, with figures in `paper/figures/`.

## Future work

These were cut deliberately, not missed:
- A spectrum of consistency levels on the freshness floor.
- Partition moves and shard splitting under load (F6 was cut for time).
- A re-embedding (model change) demo.
- A comparison against Qdrant.
- Multi-host campaigns.
