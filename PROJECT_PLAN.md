# Project Plan — Log-Backed Distributed Vector Store (v2)

**Status:** Revised after the LLM council review (`council-report-20260919-0614.html`). Implementation started 2026-10-21; **the schedule in §6a overrides §6.**
**Last updated:** 2026-10-21
**Supersedes:** v1 of this file, the single-laptop plan.
**Module breakdown:** see `docs/module-map.md` — this plan says *what* is built; the module briefs in `docs/modules/` say who owns which paths and how each part is built and tested independently (ADR-000).

This plan has two layers:
- **A core that is the same on every compute setup:** architecture, contributions, development phases, and experiments. §1–§7.
- **Three deployment profiles:** a single machine, personal machines on one LAN, and a limited cloud budget. §8.

The code never assumes a profile. Switching profiles means changing one config directory and one command. The code and the week plan stay the same. §9 says what each switch costs.

---

## 0. What changed from v1 (council verdict → edit)

| # | Council finding | Change in v2 | Where |
|---|---|---|---|
| 1 | Under hash placement, contributions (a) and (c) come out predictable. F4 is ≈ y = x | Contributions rewritten around results that can't be predicted in advance | §2 |
| 2 | Contribution (a) never ships because placement is a stretch goal | **Centroid placement is must-ship in week 4.** F4 compares hash vs. centroid | §3, §6 |
| 3 | Rebalancing is promised but split/migrate isn't planned | **One stretch goal only:** move a single partition while serving (F6). If it slips, soften the keyword claim | §3 |
| 4 | Nobody predicted the results before starting | **Day-1 pre-registration** of every figure's expected shape | §2.2 |
| 5 | F1's flat line vs. the rebuild sawtooth is rigged by construction | Add a **single-node hnswlib baseline** | §7 |
| 6 | The tail buffer may never fill | **Week-2 check** that it fills. If it doesn't, F2 becomes end-to-end log-lag | §4.4, §6 |
| 7 | Evaluation runtime is unbudgeted (~7 h per runbook run) | **Time one full run in week 2.** Runtime budget added and wired into the risk table | §7.3, §11 |
| 8 | Hardware ceiling unknown | **Day-1 capacity measurement per profile**, with a fallback ladder | §8 |
| 9 | Executor's schedule fixes | cgo spike capped at 1 person-day. Replication in week 3. Python baselines in week 2. 1M slice until week 6. `max_elements` sized for deletes | §6 |
| 10 | Figure numbers disagree between sections | **One canonical F1–F6 list** used everywhere | §7 |
| 11 | Plan cites constraints from PROJECT_CONTEXT.md without stating them | Constraints and the six keywords written out below | §1 |
| 12 | F5 "scaling" on one host measures core contention | F5 becomes **fan-out cost at fixed cores**, stated honestly per profile. The abstract names the host setup | §7, §8 |
| 13 | No writing budget, shared laptop, no plan if a teammate is out | Writing budget, machine schedule, and contingency added | §10, §11 |
| 14 | Priority is portfolio > grade > paper, but v1 was paper-heavy | README and demo are first-class deliverables with their own milestones | §6, §10 |

---

## 1. Constraints, stated here rather than by reference

**Course brief (verbatim):** "design and implementation of distributed systems capable of storing,
processing, and analyzing massive volumes of data efficiently … scaled across multiple nodes to
achieve high performance, fault tolerance, and reliability while handling growing data sizes and
user demands."

**Hard rules:**
- **It must be a built and evaluated running system.** Not a survey, a visualization, or a measurement study.
- **Fault tolerance stays in scope.** Replication, log-replay recovery, and behaviour under partial availability.
- **Do not build an index.** Use hnswlib. The contribution is the distributed layer.
- **Don't overclaim "massive".** Report scaling curves, not single points, and state the hardware.
- **Report latency as distributions.** p50/p99/p999, never the mean alone.
- **Framing:** lead with the distributed data store (sharding, replication, fault tolerance). The agent-memory workload is motivation only.
- **Do not re-propose rejected topics** (PROJECT_CONTEXT §12). Examples: another single-node streaming ANN index, or measurement studies.

**The six keywords.** Each must appear verbatim in the title or abstract:
1. approximate nearest neighbor search
2. distributed vector search
3. streaming index updates
4. index freshness
5. shard rebalancing ⚠ keep only if F6 ships, otherwise replace with "partition placement"
6. fault tolerance

**Team, timeline, and priorities:**
- 2 people over 9 weeks. A graded paper is required.
- Priorities: portfolio piece > grade > publishable paper.
- **Portfolio audience:** infrastructure engineers at companies such as Redpanda, Cockroach Labs, Temporal, and Aiven.

**Glossary.** For the README and for readers outside the field.

| Term | Meaning |
|---|---|
| ANN | Approximate nearest-neighbor search: find the k most similar vectors, fast, allowing small error |
| HNSW | Hierarchical Navigable Small World, a graph-based ANN index. This project uses the `hnswlib` implementation |
| Recall@k | Fraction of the true k nearest neighbors that a query actually returns |
| Sawtooth | Recall decays as updates accumulate, snaps back after a full rebuild, then decays again |
| Runbook | The BigANN streaming benchmark script: interleaved insert / delete / search steps |
| Virtual partition | One of 64 log partitions. Shards own sets of them, so data moves by reassigning partitions (Dynamo-style) |
| Retrievability freshness | Time from a write until the vector is actually *returned* by a search, not merely stored |

---

## 2. Contributions (rewritten) and pre-registration

### 2.1 Contributions
- **(a) Placement policy under streaming ingestion.** Hash placement vs. centroid (semantic) placement.
  - Hash placement makes every query fan out to every shard, but losing a shard costs little.
  - Centroid placement makes each query fan out to few shards, but losing one shard can wipe out a query's whole neighborhood.
  - We measure fan-out cost against availability risk, and hotspotting as the runbook inserts one cluster at a time.
- **(b) Retrievability freshness.** How long after a write a vector is actually *returned* by queries, under continuous inserts and deletes. Also what it costs to bound that time.
  - Inclusion ("stored") freshness holds by construction, so it is reported but not claimed as a finding.
- **(c) Recovery and degraded-coverage semantics.**
  - Recovery by checkpoint plus tail replay vs. full log replay.
  - The degraded-results contract: coverage metadata and `min_coverage`.
  - How recall degrades with shards reachable, per placement policy.

### 2.2 Day-1 pre-registration (first task, one hour, both people)
Write down the predicted curve for each figure in `docs/predictions.md` and commit it **before
any code exists**:

| Fig | Prediction to write down | Treat as |
|---|---|---|
| F1 | System: flat recall. Rebuild: sawtooth. Single-node hnswlib: flat, and ≥ the system's recall | Demo, unless the gap between the system and the single-node baseline is surprising |
| F2 | Retrievability lag vs. insert rate and graph size | **Finding** (unknown) |
| F3 | Full replay ≈ size ÷ insert throughput. Checkpoint+tail ≈ load + tail | Full replay = demo. **Crossover point = finding** |
| F4 | Hash ≈ straight line. Centroid = bimodal and query-dependent | Hash = demo. **Centroid curve + contrast = finding** |
| F5 | Fan-out cost grows with shard count. Hash grows faster than centroid | Partly a finding |
| F6 | Recall dips during a partition move, then recovers | **Finding** (stretch) |

Spend effort on the rows marked **finding**. When a result contradicts its prediction, it goes in the paper.

---

## 3. Scope

**Must-ship.** The same on every profile. Only the numbers change.
1. N shards over **P = 64 virtual log partitions**, target N = 4
2. **Two placement modes, both configurable:** hash, and centroid (k-means centroid → partition)
3. Replication factor 2. Each replica is an independent log consumer
4. Query router: fan-out, top-k merge, replica failover, coverage metadata, `min_coverage`
5. Log-replay recovery: full replay, and checkpoint + tail
6. Retrievability-freshness measurement, plus the tail buffer if the week-2 check justifies it
7. Evaluation on the adapted BigANN streaming runbook against **two** baselines: periodic rebuild, and single-node hnswlib
8. **README and demo script** (the portfolio deliverable), plus the paper

**One stretch goal (go/no-go at the end of week 6):**
- F6: reassign one partition to a different shard while serving, and measure the recall and p99 cost during the move.

**Out of scope:**
- Running SPFresh or FreshDiskANN live. Cite them.
- Shard splitting.
- Consistency-level spectrum, re-embedding demo, Qdrant comparison. These are README "future work" only.

---

## 4. Architecture (profile-agnostic)

```
 producer ─▶ Redpanda topic "vectors" (P=64 partitions)  ◀── source of truth
                 │  consumer groups: shard-{i}-r{j}
     ┌───────────┼───────────┐
     ▼           ▼           ▼
  shard-0     shard-1     shard-N-1     each × RF=2 replicas; hnswlib index + tail buffer
     ▲           ▲           ▲
     └──── fan-out / merge ──┘
              router  ◀── queries (+ min_offset, min_coverage)
```

### 4.1 Go ↔ hnswlib binding (week 1)
- **Default: Python sidecar.** `hnswlib` behind a local gRPC API, one per shard container. It carries no build risk.
- **cgo shim:** gets **one person-day**, and must be built and benchmarked by Tuesday night of week 1. It moves ahead only if it beats the sidecar on p99 at 1M vectors.
- Both options sit behind the single Go interface `internal/index.Index`.
- Record the decision in `docs/adr/001-ann-binding.md`.

### 4.2 Placement
- `partition = hash(namespace, id) mod 64` in hash mode, or `nearest_centroid(v)` in centroid mode.
- Centroid mode runs k-means with 64 clusters on a sample, so the runbook's 64 clusters line up with the partitions.
- A versioned **placement map** (partition → shard) lives in the router and is pushed to shards.
- F6 bumps the map version and replays the moved partition on its new owner.

### 4.3 Replication
- **Replicas are state machines fed by the log.** Each replica has its own consumer group. There is no protocol between replicas.
- Adding a replica is a config change, which is why replication moved to week 3.
- The router picks replicas by applied offset and by latency.

### 4.4 Freshness
- **Inclusion freshness:** `applied_offset ≥ write_offset`. Reported, not claimed.
- **Retrievability freshness:** the driver writes a vector, then queries with that vector until it shows up in the top-k.
  - The lag is measured **on the driver's own clock**, so skew between hosts on the LAN or cloud profiles doesn't matter.
- **Tail buffer:** vectors consumed but not yet inserted, answered by brute-force scan.
  - **Week-2 check:** instrument queue depth under the runbook's insert rate.
  - If the p99 depth is under about 10 vectors, drop the buffer. F2 then becomes end-to-end lag, broken into producer → broker → consumer → insert → retrievable.

### 4.5 Partial results
- On failure, fail over to the replica first. Degrade only when every replica of a shard is down.
- Default response: degraded results with `coverage = shards_ok/shards_total` and the list of missing partitions.
- The client sets `min_coverage`. The router fails the query if coverage falls below it.

---

## 5. Decoupling design: how profile-switching works

**Rule: no code knows which profile it runs on.** Everything that differs between profiles lives
in `deploy/profiles/<name>/`.

| Concern | Profile-agnostic (core) | Profile-specific (`deploy/profiles/<name>/`) |
|---|---|---|
| Service topology | One `deploy/compose.yaml` (Compose Spec with `deploy:` keys) | `profile.env`: N shards, RF, slice size, CPU and memory limits |
| Service discovery | Services address each other by service name (Docker DNS) | Nothing to change |
| Node placement | Placement constraints on node labels (`node.labels.role`) | `nodes.yaml`: which host gets which label |
| Launch | `make up PROFILE=<name>` | `single` → `docker compose up`. `lan` / `cloud` → `docker stack deploy` on a Swarm |
| Fault injection | `eval/faults/` interface: `kill(svc)`, `restart(svc)`, `partition(a,b)`, `delay(svc,ms)` | Backend: `docker_local` for single, or `docker_swarm` + `tc netem` over SSH for lan and cloud |
| Datasets | `eval/datasets/fetch.py` into a named volume | Where the volume lives (local disk vs. an NFS or rsync step) |
| Results | Every run writes `results/<run-id>/` plus `manifest.json` (profile, hosts, CPU, RAM, git SHA, config) | Nothing to change |
| Infrastructure lifecycle | Not applicable | `cloud` only: `infra/cloud/{up,down}.sh`, auto-shutdown timer |

**Why Swarm and Compose share one file:** the Compose Spec file runs directly under `docker compose` on one machine, and the same file deploys to a multi-host Swarm with `docker stack deploy`. Nothing is rewritten when switching profiles.

To keep behaviour identical across profiles, use only keys that both tools honour:
- Use `deploy.resources.limits`. Don't use `cpuset`.
- Use no `container_name`.
- Don't depend on `depends_on` ordering. Services retry their connections instead.

**Profile-safe coding rules (enforced in review):**
1. No `localhost` or hardcoded IPs. Addresses come from env vars or service names.
2. Every timeout, batch size, and limit comes from config.
3. Latency is measured at the client (driver or router), never by comparing clocks across hosts.
4. Every experiment script takes `--profile` and records it in the manifest. Plots group by profile and never mix profiles on one axis without labelling them.

---

## 6. Shared development phases (merged; identical for all profiles)

Every row applies to all three profiles. The only per-profile pieces are the **P-tasks**, which are
small and listed in §8.

| Wk | Track A — System | Track B — Evaluation, baselines, writing | Exit check |
|---|---|---|---|
| **1** | **Day 1:** pre-registration (both). **P-task: capacity measurement.** Repo, `compose.yaml`, profile skeleton, Redpanda up. Sidecar binding; cgo attempt with a Tuesday deadline | Fetch the 1M slice. Clone big-ann-benchmarks. Adapt the runbook to 1M. Start ground truth (GT) for larger slices in the background | ADR-001 decided. A vector round-trips log → index → query. `docs/predictions.md` committed |
| **2** | **Phase 1:** single shard consumes partitions and builds HNSW incrementally. Deletes via `markDelete` + replace, with `max_elements` sized from the runbook's peak live set. **Tail-buffer depth check** | **Python baselines:** periodic rebuild and single-node hnswlib. Early F1 sawtooth. `driver.py` v0. **Time one full runbook run** → runtime budget | F1 (baselines) drawn. Runtime budget written into §7.3 |
| **3** | **Phase 2:** 64 partitions, hash placement, router fan-out + merge, N = 2/4. **Replication RF = 2** (extra consumer groups) | Driver against the router. F1 with the real system. Paper: intro + background draft | Sharded recall within ±1% of single-node recall on static load |
| **4** | **Centroid placement** (must-ship). Placement-map versioning | F2 retrievability-freshness experiments. F4 harness ready | F2 drawn. Both placement modes pass the same tests |
| **5** | **Phase 3:** kill/restart via the `faults` interface. Full replay. Checkpoint + tail | `eval/faults/` backends. F3 recovery-time sweep | F3 drawn |
| **6** | **Phase 4:** partial-result policy, coverage metadata, `min_coverage` | F4: recall vs. fraction reachable, **hash vs. centroid** | **Must-ship complete.** Go/no-go on F6 |
| **7** | F6 stretch (partition move) *or* hardening and a soak test | **P-task: F5 campaign on the active profile.** Paper: design + implementation (Track A writes implementation) | F5 drawn. **README v1 with F1 at the top** |
| **8** | Harden, `scripts/reproduce.sh`, demo script (`make demo`: ingest → kill a shard → show coverage → recover) | **P-task: final evaluation campaign** at the largest feasible configuration. Paper: evaluation | All figures come from `reproduce.sh`. Demo recorded |
| **9** | Freeze code, tag the release, finish the README | Paper final: related work, limitations, abstract keyword check | Submission |

**Dataset rule (Executor fix):** use the 1M slice for all development and the week 2–6 figures. Larger slices only in the week 7–8 campaigns.

**Friday integration (both):** Track B's driver runs against Track A's main branch on the active profile. Nothing is merged unless that run is green.

---

## 6a. Re-baselined schedule (2026-10-21, five weeks to submission)

Implementation started on 2026-10-21, not on the date this plan was written, and about five weeks
remain. The project owner chose this squeeze. It **overrides the §6 week numbers**; the modules and
exit checks are unchanged. One person and Claude work through both tracks; the "both people"
reviews and sign-offs are done by Claude, and design decisions go to the owner.

| Wk | Dates | Build | Exit check |
|---|---|---|---|
| **1** | Oct 21–27 | M0 ✔ · M1 sidecar · M3 consumer + producer · M4 shard · M6 Profile S · M7 1M slice, runbook, GT | A vector round-trips log → index → query. ADR-001 written |
| **2** | Oct 28–Nov 3 | M8 baselines · M9 driver · M2 hash + centroid · M5 router + merge, RF = 2 · time one full run | **F1** drawn. Sharded recall within ±1% of single-node |
| **3** | Nov 4–10 | M10 faults · checkpoint + tail recovery · coverage and `min_coverage` | **F2, F3, F4** drawn. Must-ship complete |
| **4** | Nov 11–17 | F5 on Profile S only · `reproduce.sh` · `make demo` · paper draft of every section | All figures come from `reproduce.sh` |
| **5** | Nov 18–24 | Paper final · README · release tag | Submission (≈ Nov 25) |

**Cuts made now:** F6 (partition move) is dropped. F5 runs on Profile S only; Profiles L and C
are not used unless week 4 has slack. The tail buffer is built only if the week-1 check shows
it fills. Writing starts in week 2, with the implementation section written as each module lands.

---

## 7. Experiments (canonical numbering, used everywhere)

### 7.1 Figures

| Fig | What | Independent variables | Metrics | Compared against | Built in week |
|---|---|---|---|---|---|
| **F1** | Recall over runbook steps | step | recall@10, p50/p99/p999 | periodic rebuild (2–3 intervals), **single-node hnswlib** | 2 (baselines), 3 (system) |
| **F2** | Retrievability freshness | insert rate, graph size, (buffer on/off) | lag p50/p99, query p99 | inclusion freshness | 4 |
| **F3** | Recovery time | index size, ingest rate | time to catch up; time until recall ≥ target | full replay vs. checkpoint+tail | 5 |
| **F4** | Recall vs. fraction of shards reachable | fraction reachable, **placement mode** | recall@10, coverage | hash vs. centroid | 6 |
| **F5** | Fan-out cost | shard count at fixed total cores (1/2/4/8) | QPS, p99, shards touched per query | hash vs. centroid | 7 |
| **F6** *(stretch)* | Recall during a partition move | move rate | recall@10, p99 during the move | idle | 7 |

### 7.2 Reporting rules
- Report p50/p99/p999 for every latency. Use at least 3 runs per point and show the spread.
- Every figure is generated by a script in `eval/plots/` from `results/*/`.
- Each result carries its `manifest.json`. **Figure captions name the profile and the hardware.**

### 7.3 Runtime budget (fill in during week 2)
- `T_run` = the measured wall-clock time of one full runbook run at 1M on the active profile.
  - The council estimated about 7 h at 10M: 1,280 steps × 2 search passes × 10k queries at ~1k QPS.
- **Fixed levers, in order:**
  1. Search every *m*-th step instead of every step.
  2. Use a 1k query subset for the intermediate steps.
  3. Use fewer rounds (5 → 2).
- The budget must satisfy: `Σ(configs × runs × T_run) ≤ 60% of the campaign window`.
- **Measured 2026-10-22 (Profile S, i5-10210U laptop):** single-node baseline, full SIFT1M
  runbook, 1k-query subset at every search step: **`T_run` = 844 s (14 min)**. Of that, 640
  search steps × 1,000 queries ≈ 5 min; the rest is inserting 1M vectors. The system adds the
  log and RPC hops, so budget `T_run` ≈ 30 min for system runs until one is timed.
  - Budget: F1 is 3 systems (+2 extra rebuild intervals) × 3 runs ≈ 15 runs ≈ 4–7 h; F4 and F5
    are a few configurations × 3 runs each. This fits the week-2–4 nights on one laptop with
    lever 2 (1k queries) already applied; levers 1 and 3 stay in reserve.
- **Measured 2026-10-23 (Profile S, same laptop, 4 shards × RF 2, hash, after ADR-008):** the
  system on the full runbook, 1k queries at every search step: **`T_run` = 7,025 s (117 min)**.
  Writes take about 1 min in total. The 640 search steps take the rest: at about 11 s each,
  sequential queries cost p50 8.8 ms, p99 23.6 ms and p999 28.3 ms. Latency grows with tombstones,
  not with the live set: p50 is 2 ms at the start and 11 ms by step 841. Recall@10 averaged 1.0
  (minimum 0.9993).
  - Budget: at m = 1, F1's 3 system runs take about 6 h and F5's 4 shard counts × 3 runs take
    about 24 h, which does not fit. **Lever 1 applies:** searching every 4th step brings `T_run`
    to roughly 30 min, and the F5 grid to about 6 h. The search-step subset is recorded in each
    manifest (`--search-every`). F1 keeps m = 1 for its 3 system runs, so it can be compared step by
    step with the baselines.
- **Tail-buffer check (§4.4), 2026-10-23:** during that run, admin `ClusterStatus` queue depth was
  sampled every 5 s on all 8 replicas, 5,744 samples in all. It was 0 in every sample: the consumer
  keeps up with the runbook's insert rate. **The tail buffer is dropped**, and F2 is
  end-to-end lag (§4.4, risk 6).

---

## 8. Deployment profiles

Each profile has:
- a topology,
- P-tasks (the only work unique to that profile),
- a capacity ladder,
- which figures it supports well.

### Profile S — Single machine (default development profile for everyone)

- **Topology:** one host running Docker Compose. Redpanda + N×RF shards + router + driver.
  - Each container gets `deploy.resources.limits.cpus`.
  - Redpanda runs with `--smp 1 --memory 1G --overprovisioned`.
- **P-task, week 1:** run `scripts/capacity.sh`. It records cores, RAM, and disk, then loads the 1M slice into 1, 2, and 4 shards and records the RSS of each container. That gives the largest configuration that fits.
- **Capacity ladder** (shrink in this order until it fits):
  1. dataset slice 10M → 5M → 2M → 1M
  2. shard count 8 → 4 → 2
  3. RF 2 → 1, *only* for the F5 campaign (never for F3 or F4)
- **Fault backend:** `docker_local`. Kill, restart, pause. `tc netem` inside the containers for added delay.
- **Figures:**

  | Strong | F1, F2, F3, F4, F6 |
  |---|---|
  | Weak | F5 |

  F5 on one host measures fan-out cost at **fixed total cores**. Say so in the caption and the abstract ("N simulated nodes on one host, CPU-limited containers").
- **Two people, one machine:**
  - Track A owns the machine on odd days. Track B owns it for long evaluation runs, overnight and on weekends.
  - Track B does its script development against the Python baselines, which run anywhere.
  - Put the calendar in `docs/machine-schedule.md`.

### Profile L — Personal machines on the same network

- **Topology:** 2–4 machines (the two team members' own laptops or desktops) joined into one **Docker Swarm**, managed from any of them.
  - The machine with the best disk runs Redpanda and the router.
  - The other machines run shards, placed by node labels.
- **P-tasks:**
  - **Week 1:** a Swarm-join script, `deploy/profiles/lan/nodes.yaml` (labels), and a latency baseline between machines (`ping` + `iperf3`, recorded in the manifest). Run `capacity.sh` on each node.
  - **Weeks 7–8:** campaigns run over the LAN.
- **Things to control:**
  - **Heterogeneous machines.** Set identical CPU and memory limits per shard container, at or below the weakest node's capacity. Otherwise F5 measures the hardware mix.
  - **Wi-Fi jitter.** Use **wired Ethernet** for campaigns, or report the jitter band from the baseline.
  - **Personal machines are unreliable.** No campaign starts unless every node passes `make preflight`: same image SHA, clocks within 50 ms (chrony), free RAM ≥ the configured limit.
  - Fault injection uses real host failures as well as container kills. Pulling a network cable is a legitimate F4 data point, and costs nothing to try.
- **Fault backend:** `docker_swarm` over SSH. `tc netem` / `iptables` on the host for delay and partitions.
- **Capacity ladder:** the same as Profile S, applied per node. Add nodes before growing the slice.
- **Figures:**

  | Strong | F3, F4, F5 (real network, real per-node cores). This is the most "distributed" story |
  |---|---|
  | Caveat | Heterogeneous hardware, residential network. State both |

### Profile C — Limited cloud budget

- **Principle:** the cloud is **only for time-boxed evaluation campaigns**, never for development.
  - All code is finished on Profile S or L first.
  - A campaign is the exact `reproduce.sh` command, already dry-run at 1M locally.
- **Topology:** 1 broker+router VM + 4 shard VMs, all the same instance type, in one region and zone.
  - Swarm, with the same stack file and labels as Profile L.
  - Use spot or preemptible VMs for shard nodes, on-demand for the broker node, and the cheapest general-purpose type with ≥ 16 GB RAM.
- **P-tasks:**
  - **Week 1:** `infra/cloud/up.sh` / `down.sh` using the provider CLI, with a single `CLUSTER_SIZE` variable.
    - Every VM runs `shutdown -h +<campaign_hours*60>` at boot, as a hard cost cap.
    - Set a **billing alert at 50% and 90%** of the budget.
  - **Week 2:** one 1-hour smoke campaign to calibrate `T_run` in the cloud.
  - **Weeks 7–8:** F5 plus the final campaign.
- **Budget formula (fill in):**
  - `cost ≈ VMs × hourly_rate × campaign_hours × 1.2` (the 1.2 covers storage, egress, and reruns).
  - Get `campaign_hours` from §7.3. If the formula exceeds the budget, reduce configurations (fewer F5 points) before reducing runs per point.
- **Results:** `rsync` `results/` back after every run, and before `down.sh`. Never leave data only on spot VMs.
- **Fault backend:** `docker_swarm` over SSH, same as Profile L. Real VM stop/start calls give node-level failures in F3 and F4.
- **Figures:**

  | Strong | **F5** (homogeneous nodes, real network: the most defensible scaling curve), F3 at larger sizes |
  |---|---|
  | Run locally instead | F1, F2, F6 (need no cloud) |

### Profile-to-figure matrix

| | F1 | F2 | F3 | F4 | F5 | F6 |
|---|---|---|---|---|---|---|
| **S** single | ✅ | ✅ | ✅ | ✅ | ⚠ fixed-core fan-out only | ✅ |
| **L** LAN | ✅ | ✅ (driver clock) | ✅✅ real host loss | ✅✅ | ✅ caveat: mixed hardware | ✅ |
| **C** cloud | run locally | run locally | ✅✅ at scale | ✅ | ✅✅ best | run locally |

**Recommended combination.** Every row is optional except S:
- **S** for all development and for F1, F2, and F6.
- Add **L** for F3 and F4 if two machines are available.
- Add **C** only for the week-7/8 F5 campaign, if there is budget.

The paper's evaluation section states which profile produced each figure.

---

## 9. Switching between profiles

Code, week plan, and experiments never change on a switch. The table lists everything that does.

| From → To | Work | Time |
|---|---|---|
| S → L | Join the Swarm, write `nodes.yaml`, run `make preflight`, run `capacity.sh` on each node | ~½ day |
| S → C | Fill in the `up.sh` variables, run the 1-hour calibration campaign, set billing alerts | ~1 day (plus waiting on the provider account) |
| L → C | Reuse the stack file and labels. Only the `up.sh` / `down.sh` lifecycle is new | ~½ day |
| L or C → S | `make up PROFILE=single`. Drop to the S capacity ladder | < 1 hour |

**Guard:** CI (or `make check`) runs the integration test on Profile S on every merge. S therefore always works and is the fallback when any other setup goes away.

---

## 10. Paper, README, and writing budget

- **Writing budget:** each person spends about 1 day per week writing from week 3 onward. The final week is mostly writing.
  - Track A owns the Design and Implementation sections.
  - Track B owns Intro, Background, Related Work, and Evaluation.
  - Both review everything.
- **README** (the portfolio deliverable):
  - Opens with one sentence ("search stays accurate while data changes and machines fail"), then F1, then `make demo`.
  - v1 in week 7, final in week 9.
  - Publish the evaluation data and `reproduce.sh` separately from the code.
- **Paper outline:**
  1. **Intro.** Lead with the distributed store; the index is a cache of an expensive computation; agent memory is the motivation.
  2. **Background.** ANN, the HNSW update problem, the sawtooth.
  3. **Related work:**
     - FreshDiskANN, SPFresh, LSM-VEC, IP-DiskANN, UBIS
     - BatANN
     - Kreps "The Log", DDIA ch. 11, Dynamo
  4. **Design:**
     - log and virtual partitions
     - hash vs. centroid placement
     - replicas as state machines fed by the log
     - freshness definitions
     - the degraded-coverage contract
  5. **Implementation:** Go/gRPC, the binding choice (ADR), Redpanda, profile-agnostic deployment.
  6. **Evaluation:** F1–F5 (F6 if built), the per-figure profile, the pre-registered predictions vs. the actual results.
  7. **Limitations:**
     - hardware per profile
     - slice sizes
     - no live SPFresh comparison
  8. **Conclusion.**
- **Abstract checklist:**
  - All six keywords appear.
  - The host setup is named, e.g. "4 shard nodes on commodity machines over a LAN" or "N simulated nodes on one host".
  - "Novel curve" is claimed only for the centroid-placement result in F4, and only with a citation check (no prior curve found in the BatANN, SPFresh, or Big ANN reports).

---

## 11. Risks

| Risk | Level | Mitigation |
|---|---|---|
| Evaluation runtime exceeds the campaign window | **HIGH** | Time a run in week 2 (§7.3). Use the fixed shrink levers |
| Capacity ceiling lower than planned | **HIGH** | Day-1 `capacity.sh`. Per-profile ladder (§8) |
| The cgo spike eats week 1 | MED | 1 person-day, Tuesday deadline, sidecar is the default |
| Centroid placement causes hotspots that stall ingestion | MED | That is a result, not a bug. Record it for F4/F5. Cap per-partition insert rate if it blocks the runbook |
| Tail buffer never fills | MED | Week-2 check. Fall back to the F2 lag-breakdown design |
| A personal machine (Profile L) disappears mid-campaign | MED | `make preflight`. Results rsync'd per run. Fall back to S |
| Cloud overspend (Profile C) | MED | Auto-shutdown at boot, billing alerts, cloud only for campaigns |
| One teammate unavailable for about a week | MED | ADRs and weekly notes in `docs/`. Friday integration keeps both tracks runnable by either person. **Cut order: F6 → F5 larger configurations → F2 buffer variant** |
| Shared single machine blocks parallel work | LOW–MED | Machine schedule. Track B develops against the Python baselines |
| Replica graphs differ, so recall differs | LOW | Measure it and report it as a finding |
| Stretch goal eats writing time | MED | Hard go/no-go in week 6. Writing budget is fixed |

---

## 12. Repository layout

```
project/
├── PROJECT_CONTEXT.md  PROJECT_PLAN.md  README.md  Makefile
├── docs/  adr/  predictions.md  machine-schedule.md  weekly-notes/
├── proto/vectorstore/v1/        # Shard, Router, Admin gRPC APIs
├── cmd/  shard/ router/ producer/ admin/
├── internal/
│   ├── config/      # env-driven config; no profile knowledge
│   ├── index/       # Index interface; sidecar client | cgo impl
│   ├── placement/   # hash + centroid modes; versioned placement map
│   ├── consumer/    # Redpanda consumer, offsets, replay, checkpoint
│   ├── tailbuf/     # (conditional on week-2 check)
│   ├── merge/       # k-way top-k merge
│   └── metrics/
├── sidecar/                     # Python hnswlib gRPC server (default binding)
├── deploy/
│   ├── compose.yaml             # single source of topology (Compose Spec + deploy keys)
│   └── profiles/
│       ├── single/  profile.env
│       ├── lan/     profile.env  nodes.yaml  swarm-join.sh
│       └── cloud/   profile.env  nodes.yaml
├── infra/cloud/  up.sh  down.sh  # Profile C lifecycle only
├── eval/
│   ├── datasets/  runbooks/  gt/
│   ├── baselines/  rebuild.py  single_node.py
│   ├── driver.py                # --profile; writes results/<run-id>/manifest.json
│   ├── faults/    base.py  docker_local.py  docker_swarm.py  netem.py
│   └── plots/     f1.py … f6.py
├── scripts/  capacity.sh  preflight.sh  reproduce.sh
├── results/
└── paper/
```

**Reused, not written:**
- hnswlib, Redpanda
- big-ann-benchmarks: runbooks, dataset fetchers, ground-truth tooling
- FAISS `IndexFlat` for exact ground truth
- franz-go, grpc-go, the Prometheus client
- Docker Compose / Swarm

---

## 13. Verification

- **Unit tests:**
  - Go: merge, placement (both modes), offset tracking, placement-map versioning.
  - Python: runbook parsing, recall computation.
- **Integration (every merge, Profile S):** `make up PROFILE=single` → driver on a 100k slice. Checks:
  - recall@10 ≥ 0.9, and every step completes
  - kill one replica → no drop in coverage
  - kill both replicas of one shard → `coverage` matches the ground truth
- **Portability check (whenever L or C is used):** `make preflight` passes. The 100k integration run gives recall within ±1% of Profile S on the same slice.
- **Recovery correctness:** after replay, the replayed replica's applied offsets equal its peer's, and recall is within 1% of the value before the failure.
- **End to end:** `scripts/reproduce.sh --profile <p>` regenerates every figure available on that profile from a clean clone.

---

## 14. Day 1 (in order)

1. **Pre-registration (1 hour, both):** write `docs/predictions.md` from the §2.2 table and commit it.
2. `git init`. Scaffold `deploy/compose.yaml` and `deploy/profiles/single/`. Bring up Redpanda.
3. Run `scripts/capacity.sh` on every machine you have. Record the results, and decide which profiles are available now.
4. **Track A:** `pip install hnswlib` in the sidecar, load 1M SIFT vectors, and start the cgo shim (Tuesday deadline).
   **Track B:** fetch the 1M slice, clone big-ann-benchmarks, and start adapting the runbook.
