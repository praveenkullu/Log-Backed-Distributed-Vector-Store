# Project Handoff — Log-Backed Distributed Vector Store

**Status:** Topic selected, abstract written, evaluation protocol identified. Implementation not started.
**Last updated:** 2026-09-19

This document is the single source of context for anyone (human or agent) picking up this
project. Read sections 2, 4, and 11 before proposing any design change — they encode
constraints that were arrived at by elimination and are expensive to rediscover.

---

## 1. What this project is

**Working title:** *A Log-Backed Distributed Vector Store for Continuously Updated Similarity Search*

**One line:** A horizontally scalable approximate-nearest-neighbor index that treats a durable
append-only log as the source of truth and the distributed index as derived state, so that
search quality survives continuous ingestion, shard rebalancing, and node failure.

### Abstract (long, ~290 words)

> Approximate nearest neighbor (ANN) search over high-dimensional embeddings has become a core
> workload in retrieval, recommendation, and retrieval-augmented generation. Production
> deployments increasingly ingest embeddings continuously rather than in bulk, but most vector
> indexes assume a largely static corpus: updates accumulate in a secondary structure and are
> folded in through periodic global rebuilds, producing recurring degradation in both recall and
> tail latency. Recent systems — FreshDiskANN, SPFresh, and LSM-VEC among others — have addressed
> incremental update on a single node. The distributed layer remains comparatively unexamined: how
> vectors should be partitioned across nodes under continuous ingestion, how shards should be
> rebalanced as the data distribution drifts, and what quality and correctness guarantees survive
> node failure.
>
> This project designs and implements a horizontally scalable vector store that treats a durable
> append-only log as the authoritative record and the distributed index as derived state. Ingestion
> arrives as a stream; each shard maintains a graph index incrementally; queries fan out across
> shards and merge. Shards split and migrate as data volume grows, and a failed shard is
> reconstructed by replaying the log rather than restoring a snapshot. The design targets the
> small-batch, interleaved read/write pattern characteristic of agent memory systems, where
> reconstruction-based approaches are prohibitively expensive.
>
> Evaluation focuses on three properties the periodic-rebuild baseline handles poorly: recall@k and
> p99 query latency sustained under continuous updates, recovery time as a function of index size
> and ingestion rate, and search quality under partial availability when a fraction of shards is
> unreachable. Experiments use standard billion-scale benchmarks and report scaling behavior across
> node counts rather than single-point results.

### Abstract (short, ~154 words)

> Approximate nearest neighbor search over high-dimensional embeddings underpins retrieval,
> recommendation, and retrieval-augmented generation. Production systems increasingly ingest
> embeddings continuously, but most vector indexes assume a static corpus, folding updates in
> through periodic global rebuilds that cause recurring degradation in recall and tail latency.
> Incremental update has been addressed on a single node. The distributed layer has not.
> Partitioning under continuous ingestion, rebalancing as the data distribution drifts, and
> preserving guarantees across node failure all remain open.
>
> This project implements a horizontally scalable vector store that treats a durable append-only
> log as authoritative and the distributed index as derived state. Shards maintain their indexes
> incrementally, split as volume grows, and are reconstructed by log replay after failure.
> Evaluation measures index freshness — recall@k and p99 latency sustained under continuous updates
> — recovery time against index size, and search quality under partial shard availability, using
> standard billion-scale benchmarks across varying node counts.

### Keywords

> Approximate nearest neighbor search; distributed vector search; streaming index updates;
> index freshness; shard rebalancing; fault tolerance

Ordering is deliberate: the first two place the work in a field for indexers and skimming
reviewers; the last four carry the contribution. Cap at six. Every keyword should appear verbatim
in the title or abstract — "index freshness" was added to the short abstract specifically to
satisfy this.

---

## 2. Assignment constraints (hard)

The course brief, verbatim:

> "This project focuses on the design and implementation of distributed systems capable of storing,
> processing, and analyzing massive volumes of data efficiently. It explores how big data workloads
> can be scaled across multiple nodes to achieve high performance, fault tolerance, and reliability
> while handling growing data sizes and user demands."

**It is a systems project.** The deliverable must be a built and evaluated running system. Not a
visualization, not a tool, not a measurement study of someone else's system, not a survey.

### Clause-by-clause fit

| Clause | Fit | Notes |
|---|---|---|
| Design and implementation of distributed systems | Direct | Core of the project |
| Storing massive volumes of data | Yes | See "massive" caveat below |
| Processing | Yes | Stream ingestion, incremental index maintenance, shard split/merge |
| Analyzing | Yes | Similarity search is the analytical query. Weakest clause — a picky grader may poke here |
| Scaled across multiple nodes | Strongest | Sharding, fan-out, rebalancing |
| High performance | Yes | recall@k and p99 latency are headline metrics |
| Growing data sizes and user demands | Yes | Shard splitting as data grows, fan-out as load grows |
| **Fault tolerance and reliability** | **Was a gap — now closed** | See below |

### The fault-tolerance requirement (do not drop this)

The original project framing was about placement policy and freshness only, which **did not
address fault tolerance at all** despite it being explicit in the brief. The fix, now part of the
design:

1. **Replicate each shard; the log is the source of truth.** The index is derived state. A failed
   shard is rebuilt by replaying the log, not by restoring a snapshot. This yields a measurement
   nobody publishes: recovery time as a function of index size and update rate.
2. **Characterize recall under partial availability.** When one of N shards is down, fan-out
   queries return partial results. Decide and justify: fail the query, or return degraded results?
   If degraded — by how much? *Recall as a function of the fraction of shards reachable* appears to
   be an unmeasured quantity in vector systems. This is the graceful-degradation story the brief
   is asking for and it is cheap to measure.

This reframing is stronger than the original pitch. "Freshness and rebalancing" is a performance
story. "Freshness, rebalancing, *and* what correctness survives node loss" is a distributed systems
story.

### The "massive volumes" honesty problem

Two shards and a million vectors on a laptop is not massive. Do not pretend otherwise. Run against
a recognized billion-scale benchmark dataset at whatever slice the hardware supports, and **report
the scaling curve rather than a single point**. That is what the SPFresh/DiskANN line of work does
and it lets the project claim the right evaluation framework honestly.

---

## 3. Background — why this problem exists

Condensed history. Needed for writing the introduction and related-work sections.

**Exact nearest-neighbor search dies in high dimensions.** Concentration of distances: as
dimensionality grows, the distance from a query to its nearest neighbor converges toward the
distance to its farthest neighbor. Space-partitioning indexes have nothing left to prune and
degrade to linear scan. Hence *approximate* NN search — trade exactness for orders of magnitude in
speed. Every downstream design decision flows from this bargain.

**Four eras:**

| Era | Approach | Key work | Core insight |
|---|---|---|---|
| 1998–2010 | Hashing | LSH (Indyk & Motwani, STOC 1998) | Similar points collide with high probability. Provable guarantees, mediocre in practice |
| 2011–2016 | Quantization | Product Quantization (Jégou/Douze/Schmid, TPAMI 2011) → FAISS | Bottleneck is memory bandwidth, not compute. Compress vectors into short codes |
| 2016–2019 | Graphs | HNSW (Malkov & Yashunin) | Proximity graph + greedy walk + hierarchy for long hops. Dominates recall-vs-speed. Requires RAM |
| 2019–2021 | Disk | DiskANN (Subramanya et al., NeurIPS 2019) | Graph on SSD, compressed routing representation in memory. Billion-scale on one box |

Then embeddings went mainstream — Milvus, Weaviate, Pinecone, Qdrant, pgvector — and RAG after
late 2022 made vector search product infrastructure rather than ML-infrastructure trivia.

### The update problem (this is the intellectual core)

**Every index above was designed for a corpus that does not change**, by necessity, because each
has a training step that bakes in the shape of the data:

- **HNSW graph quality is insertion-order dependent.** A node's neighbor list depends on what was
  already in the graph when it arrived. Insert into a mature graph and new nodes get poor neighbor
  lists. Repeat a million times and navigability degrades.
- **Deletion is worse.** You cannot cleanly remove a node from a proximity graph without repairing
  every edge pointing at it. Implementations tombstone instead; the graph fills with holes.
- **Partitions and codebooks drift.** IVF partitions come from k-means on a sample; PQ codebooks
  from training on a sample. Embedding distributions drift constantly (model changes, user changes,
  content changes), so those structures end up describing data that no longer exists.

The industry answer everywhere: accumulate updates in a small secondary index, search both and
merge, periodically rebuild the whole thing. **This produces the sawtooth** — recall and tail
latency degrade continuously until rebuild, snap back, degrade again — and the rebuild costs hours
of compute over the entire corpus to absorb a day of writes.

**FreshDiskANN (2021) and SPFresh (SOSP 2023) attacked this.** SPFresh's LIRE replaces global
rebuild with lightweight local rebalancing: when a partition gets too large or small, split or
merge just that partition and reassign only affected vectors. IP-DiskANN, LSM-VEC, UBIS and LIOS
followed. **This is now largely solved on a single node.**

### Where it is not solved — the project's gap

Nearly all of that work is single-node. Sharding introduces questions none of it answers:

- **How to partition?** Random sharding is trivial but makes every query fan out to every node —
  query cost scales with cluster size, defeating the purpose. Semantic sharding routes to few
  shards but creates hotspots and breaks under distribution drift.
- **What happens under drift?** Boundaries chosen on day one are wrong on day thirty. Vectors must
  migrate between machines while queries are served. Studied in bytes moved; **not studied in
  recall cost**.
- **What survives failure?** If one of eight shards is unreachable, a fan-out query returns results
  from seven. It does not error — it silently returns worse answers. How much worse? No published
  curve.
- **What does freshness mean here?** For a KV store, write-visibility is a well-defined consistency
  question. For similarity search, visibility is *graded*, not binary — a vector can be in the index
  but poorly connected, findable in principle and unreachable in practice. No accepted definition.

**Why now: agents.** RAG over a document corpus is mostly-read — index once, query often. Agent
memory is the opposite: every interaction writes, in small batches, continuously, interleaved with
reads, with per-agent isolation. That is the adversarial case for every index above, and current
literature names it explicitly as open (small-batch inserts scatter across clusters despite semantic
coherence, degrading efficiency and recall; reconstruction-based designs are prohibitively
expensive at that update rate).

### The one-sentence framing

> **An index is a cache of an expensive computation over data.** Caches go stale. Distributed caches
> go stale unevenly. This project asks what guarantees can be given about that staleness, what they
> cost, and what correctness survives when part of the cache disappears.

This is why it is a distributed systems project and not an ML project. It is the same pattern as a
Kafka topic feeding a materialized view, or CDC feeding a read replica.

---

## 4. Prior art — READ BEFORE PROPOSING ANYTHING

**Novelty is the binding constraint on this project.** Several earlier candidate topics were
rejected specifically for being derivative. Verify novelty before proposing a direction.

### Occupied — do NOT build these

| Space | Existing work |
|---|---|
| Single-node dynamic/streaming ANN index | FreshDiskANN, SPFresh, IP-DiskANN, LSM-VEC, UBIS, LIOS, Quake. **Crowded — you would be the seventh** |
| TLA+ / protocol visualization | Spectacle, tla-web, TLA+ animation modules, state-graph explorers, Runway |
| Raft visualization | raft.github.io, thesecretlivesofdata.com, and many more |
| Vector-clock trace visualization | ShiViz |
| Headless consistency checking | Elle, Jepsen, TxCheck, Troc, APTrans |

### Thin / open — where the contribution lives

- **Distributed vector search.** Only recently getting serious attention (BatANN, April 2026,
  "High Throughput Distributed Disk-Based Vector Search"). Sharding, routing, rebalancing largely
  unexamined.
- **Agentic memory workloads.** Named as open. Pancake (hierarchical memory for multi-agent LLM
  serving) is the closest adjacent work.
- **Recall under partial shard availability.** No published curve found.
- **Freshness semantics for distributed similarity search.** No accepted definition.

### Contribution statement

**The contribution is NOT the index.** Use HNSW via hnswlib; do not reinvent it. The contribution
is (a) the placement and rebalancing policy, (b) a freshness guarantee — how long after a write is
it guaranteed visible to a query, and what does holding that bound cost in recall and p99 — and
(c) the fault-tolerance characterization.

---

## 5. System design

```
                    ┌──────────────┐
  embeddings ─────▶ │  Kafka log   │  ◀── source of truth, authoritative
                    └──────┬───────┘
                           │ consume
            ┌──────────────┼──────────────┐
            ▼              ▼              ▼
      ┌──────────┐   ┌──────────┐   ┌──────────┐
      │ Shard 0  │   │ Shard 1  │   │ Shard N  │   ◀── derived state
      │ HNSW idx │   │ HNSW idx │   │ HNSW idx │       replicated
      └──────────┘   └──────────┘   └──────────┘
            ▲              ▲              ▲
            └──────────────┼──────────────┘
                    fan-out │ merge
                    ┌───────┴──────┐
   query ─────────▶ │ Query router │
                    └──────────────┘
```

### Components

| Component | Responsibility |
|---|---|
| **Log** | Durable append-only record of all vector inserts/deletes. Authoritative. Kafka or Redpanda |
| **Shard** | Owns a partition of the vector space. Maintains an HNSW index incrementally from the log. Replicated |
| **Query router** | Fans out queries to relevant shards, merges top-k, handles partial results |
| **Rebalancer** | Detects distribution drift, splits/merges/migrates shards while serving |
| **Recovery** | Rebuilds a failed shard's index by log replay |

### Design decisions already made

- **Log as source of truth, index as derived state.** Enables replay-based recovery and gives the
  project its distributed-systems framing.
- **Per-namespace isolation** — one agent, one memory space. Motivates the small-batch interleaved
  workload without making the project about agents.
- **Do not build the index.** hnswlib for HNSW.

### Design decisions still open

- **Partitioning scheme.** Random (simple, fan-out = N) vs. semantic/clustered (low fan-out,
  hotspot and drift risk). This is a core experimental variable — consider making it configurable
  and measuring both.
- **Replication factor and consistency model** for shard replicas.
- **Partial-result policy.** Fail the query or return degraded results? Must be justified either way.
- **Freshness bound.** What guarantee to offer, and how to enforce it.

---

## 6. Evaluation plan

### Use the Big ANN Benchmarks streaming runbook

This is the single highest-value practical resource. The NeurIPS'23 Big ANN Challenge moved past
classical uniform indexing to harder variants — filtered, out-of-distribution, sparse, and
**streaming** — on the grounds that the simple case is adequately solved.

**Their streaming runbook:** cluster 10M points into 64 clusters, then run 1280 batches across 5
rounds. Each round is 256 steps of: insert a sample from one cluster → search with all queries →
delete a fraction of that cluster → search again. An 8GB memory limit is imposed specifically to
force implementations to genuinely evict deleted data rather than accumulate tombstones.

**Adopt this protocol.** It saves weeks of arguing about what a fair experiment looks like, it is
what reviewers recognize, and it was deliberately designed for participants with modest compute.

### Headline metrics

1. **Index freshness** — recall@k and p99 query latency sustained under continuous updates, vs. a
   periodic-rebuild baseline. Expected result: baseline shows recall sawtooth, this system shows a
   flat line.
2. **Recovery time** as a function of index size and ingestion rate (log replay).
3. **Recall under partial availability** — recall@k as a function of the fraction of shards
   reachable. Likely the most novel single figure in the paper.
4. **Scaling curve** across node counts, not single-point results.

### Baselines

- Periodic global rebuild (the straw man the whole project is arguing against)
- SPFresh (current single-node reference point)
- FreshDiskANN

### Reporting discipline

**Report distributions, not averages.** p50/p99/p999, never mean latency alone. Describe methodology
precisely enough to reproduce. This discipline is most of what separates a real evaluation from a
class assignment.

---

## 7. Tech stack

### Decided

| Layer | Choice | Rationale |
|---|---|---|
| Service language | Go | Existing strength; gRPC experience |
| RPC | gRPC | Existing strength |
| Index | hnswlib | Reference HNSW implementation. Do not rewrite |
| Log | Kafka or Redpanda | Redpanda is a single binary, easier locally |
| Orchestration | Docker Compose | Sufficient for cluster simulation |

### Open — DECIDE IN WEEK ONE

**Go has no serious native ANN library.** Options: cgo-bind hnswlib, or run each shard's index as a
Python/C++ sidecar behind the Go service. **This shapes the whole architecture** and must be settled
before anything else is built.

### Baselines / reference implementations

- FAISS — IVF and PQ baselines
- DiskANN (Microsoft, open source) — disk-resident baseline

---

## 8. Build phases

Suggested sequencing with an explicit degradation path.

| Phase | Deliverable |
|---|---|
| 1 | Single shard, HNSW index fed from a Kafka topic. Query path end to end. Settle the Go/ANN binding question |
| 2 | Multiple shards, query fan-out and merge. Fixed placement |
| 3 | Shard replication. Log-replay recovery. **Measure recovery time** |
| 4 | Partial-availability behavior. **Measure recall vs. fraction of shards reachable** |
| 5 | Rebalancing under distribution drift |
| 6 | Full evaluation against the BigANN streaming runbook |

**Degradation path (important).** If rebalancing (phase 5) does not work out, the project is still
complete: a working sharded, replicated index with a recall-over-time evaluation and a
fault-tolerance characterization is a finished system. This is why this topic was chosen over
alternatives that either work or produce nothing.

**If under ten weeks or working solo:** cut to two shards with fixed placement, and make the
freshness + partial-availability measurements the entire contribution.

---

## 9. Resources

### Papers — read in this order

1. **Malkov & Yashunin, HNSW** (arXiv 2016, TPAMI 2018) — the index being used. Study the
   *insertion algorithm* specifically; that is where update degradation originates.
2. **Jégou, Douze & Schmid, Product Quantization** (TPAMI 2011) — why compression exists here.
3. **Subramanya et al., DiskANN** (NeurIPS 2019) — graph indexes beyond memory.
4. **Singh et al., FreshDiskANN** (arXiv 2021) — first serious treatment of streaming updates.
   **The project's problem statement comes from here.**
5. **Xu et al., SPFresh** (SOSP 2023) — primary baseline and current single-node reference. Read
   LIRE closely.

Then skim **LSM-VEC** (arXiv 2505.17152), **UBIS**, **IP-DiskANN** — not for technique but for
*evaluation methodology*, which this project imitates.

Adjacent/recent: **BatANN** (April 2026, distributed disk-based vector search), **Pancake**
(hierarchical memory for multi-agent LLM serving), **ANN-Cache** (2026).

### Benchmarks and datasets

- **Big ANN Benchmarks** — `github.com/harsha-simhadri/big-ann-benchmarks`
- **NeurIPS'23 competition report** — arXiv 2409.17424 (streaming track protocol, evaluation metrics)
- **NeurIPS'21 competition report** — PMLR v176 (billion-scale datasets and methodology)
- **VIBE** — arXiv 2505.17810. Argues ANN-Benchmarks datasets no longer reflect modern embedding
  workloads. **Read before picking datasets.**
- Datasets: SIFT1B/BIGANN, Deep1B, MS Turing-ANNS-1B, MS MARCO embeddings

### Systems background

- **Kleppmann, *Designing Data-Intensive Applications*, ch. 11** — derived data and stream
  processing. The conceptual frame for the entire log-as-source-of-truth design.
- **Kreps, "The Log"** (2013) — same idea, shorter, from the Kafka side.
- **Dynamo** (SOSP 2007) — consistent hashing and partitioning. Needed for shard placement, and the
  source of the vocabulary the design should be written in.

---

## 10. Open questions — need answers before detailed planning

1. **Timeline.** How many weeks? Under ten changes the scope substantially (see §8).
2. **Solo or team?** If team, how many.
3. **Compute budget.** Determines the dataset slice and how honestly "massive volumes" can be
   claimed. GPUs are *not* required for this project.
4. **The Go/ANN binding decision** (§7) — blocks everything.
5. **Whether a written paper is a graded deliverable** or only the system.

---

## 11. Framing and writing guidance

**Lead with the distributed data store, not with agents.** If the proposal opens with "agentic
memory," a conservative grader may read it as an AI project wearing a systems costume. Invert it:
lead with sharding, replication, fault tolerance, and elastic scale-out; use the agent workload as
the *motivation* for why the update pattern is hard. Same project, but the second framing sits
squarely inside the assignment brief.

**Do not overclaim scale.** Report scaling curves, not single points (§2).

**Report distributions, not averages** (§6).

**Portfolio priority.** Deliverables ranked: portfolio piece for job applications > solid grade >
publishable paper. Practical implications:
- The repo README matters as much as the code. Lead it with the recall-over-time figure.
- Publish the evaluation data and a reproduction script separately from the implementation.
- Target audience is infrastructure engineers at companies like Redpanda, Cockroach Labs, Temporal,
  Aiven. Write for them.

---

## 12. Rejected alternatives — do not re-propose

Recorded so this ground is not re-covered. Each was considered and ruled out for the reason given.

| Alternative | Why rejected |
|---|---|
| Object-storage-native log (diskless Kafka, KIP-1150 style) | Best career fit of anything considered, but judged too advanced for the timeline. **Revisitable only if scope is cut to ~35%**: single partition set, no compaction, S3 `If-Match` CAS coordinator |
| Failure-recovery benchmarking of Kafka/Redpanda | Measurement study, not a system. Also judged not novel enough |
| Single-node vs. distributed engine crossover study | Same |
| Iceberg small-files / compaction tuning | Same |
| Kafka Share Groups (KIP-932) benchmarking | Same |
| Cost modeling tool across streaming architectures | Not a system |
| Exactly-once pipeline verification harness | Not novel enough |
| Chaos testing existing systems | Not a system of one's own |
| Isolation-anomaly playground (interactive) | Visualization/tool, not a system |
| Kafka ISR failure-mode explorer | Same |
| Consensus protocol comparison under failure | Same |
| KV-cache-aware router for LLM serving | Strong topic, but requires GPU access |
| Another single-node dynamic ANN index | Crowded field — seventh entrant (§4) |
