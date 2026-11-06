# Decision brief — 2026-10-27 (end of week 1)

Three items are open. Two of them need a decision from you, and the third needs only machine time.
This note gives the context for each one: what is decided, what it costs, and what I recommend.

---

## 1. Where the project stands

**What it is.** It is a log-backed distributed vector store. Redpanda is the source of truth.
Each of 4 shards × RF 2 holds one hnswlib graph per partition (64 partitions; ADR-003) and
rebuilds its state by replaying the log. The router fans each query out to the shards, merges the
top-k, and reports coverage instead of failing. The contribution is the distributed layer, not
the index.

**Built and tested with fakes:**
- M0 contracts (v1.4, ADRs 001–008)
- M1 sidecar, M2 placement, M3 consumer/producer, M4 shard, M5 router/admin
- M7 data (SIFT1M, runbook, GT), M8 baselines, M9 driver
- M10 faults and M11 plots

**Running for real:** the whole stack runs on Profile S (this laptop: i5-10210U, 4C/8T, 15 GiB).
One full F1 system run is done: 117 min, recall 1.000, p50/p99 8.8/23.6 ms.

**Schedule (PROJECT_PLAN §6a; due ≈ Nov 25):**

| Week | Dates | Exit check | State |
|---|---|---|---|
| 2 | Oct 28–Nov 3 | F1 drawn; sharded recall within ±1% of single-node | Drawn with 1 of 3 system runs. The ±1% check fails, in the "too good" direction (see §4). |
| 3 | Nov 4–10 | F2, F3, F4 drawn | F2 can run now. **F3 and F4 are blocked by §2.** |
| 4 | Nov 11–17 | F5, `reproduce.sh`, `make demo`, paper draft | F5 can run now. |
| 5 | Nov 18–24 | Paper final, README, tag | — |

**Figures and data needed:**

| Fig | Needs | Blocked by |
|---|---|---|
| F1 | 2 more system runs (≈ 2 h each) | machine time only (§3) |
| F2 | ≥ 3 runs | nothing |
| F3 | full replay vs. checkpoint+tail × several index sizes × 3 runs | **Docker socket (§2)** |
| F4 | hash vs. centroid × fractions reachable × 3 runs | **Docker socket (§2)** |
| F5 | {hash, centroid} × N ∈ {1,2,4,8} × 3 runs = 24 runs at `--search-every 4` | nothing; the run time is not measured yet (see §3) |

The laptop runs one campaign at a time, so all of these runs queue on the same machine. Machine
time is the scarce resource.

---

## 2. Decision: how F3 and F4 break the cluster (Docker socket)

### What is decided

F3 kills or stops a replica, restarts it, and samples recovery every 200 ms. F4 kills every
replica of 1, 2 or 3 shards and measures per-query recall. The driver does both through
`eval/faults/docker_local.py`, which runs `docker kill/stop/start` against the Compose
containers.

On Profile S the driver runs **inside a container** (`driver` service in `deploy/compose.yaml`)
so that it can reach `router:50052` and `redpanda:9092` by service name. That container has:
- no Docker socket mounted;
- no `docker` CLI installed (`deploy/Dockerfile.driver` is `python:3.12-slim` plus build tools).

So `driver.py --figure f3/f4` cannot inject faults. I asked to mount `/var/run/docker.sock`
and you declined. The question is still open.

### What exists today

`scripts/fault-check.py` splits the work. It injects faults **on the host** with the same
`docker_local` backend, and runs the searches in a throwaway driver container
(`scripts/f4search.py`). It verified M10's criterion on the real stack:
- one replica killed → coverage 1.0;
- both replicas of shard 0 killed → coverage 0.75, recall 0.999 against the covered-partition GT.

It is a one-off check, though. It does not write a results directory, so the plots cannot read
its output.

### Options

**A. Mount the socket in the driver container, only for the f3/f4 campaigns.**
- **Change:**
  - A Profile S override adds `/var/run/docker.sock` to `driver`.
  - Add the `docker` CLI to `Dockerfile.driver`.
  - This is a deploy change (M6 paths), not a contract change, so no ADR is needed.
- **Cost:** about 1 hour. The existing `driver.py --figure f3/f4` code then runs as written.
  - It was tested against fakes and `fakerouter.py`.
  - Its fault backend was tested on real throwaway containers.
- **Risk:** the socket gives the container root-equivalent control of the host's Docker
  daemon. Mitigations:
  - The driver is our own code, built from this repo.
  - The service is in `profiles: [tools]`, so it runs only when invoked.
  - The override can live in a separate file used only for these campaigns.
- **Profile L:** Swarm needs the same thing on a manager node (`docker_swarm` backend), so
  this choice carries over.

**B. Keep faults on the host and turn `fault-check.py` into a campaign runner.**
- **Change:** new host-side orchestration. The host process issues kill/restart. The
  containerised driver samples and writes `recovery.jsonl`/`latency.jsonl`. `events.jsonl`
  is merged into the same run directory.
- **Cost:** roughly 1–2 days.
  - F3's timing is the hard part. Recovery `t_us` is measured from the restart, and the plot
    lines the fault window up against the sampling on one clock.
  - Host and container share the kernel clock on Profile S, so this works there, but it is
    new code that has to be tested.
  - It duplicates `driverlib/faultruns.py` across a process boundary.
- **Risk:** nothing new on the host. Schedule risk falls on week 3, which is already F2/F3/F4.

**C. Run `driver.py` directly on the host.**
- **Change:**
  - Publish router and Redpanda ports in a Profile S override.
  - Make Redpanda advertise a host-reachable listener.
  - Build `cmd/producer` for the host.
- **Cost:** about half a day, but fiddly. Redpanda's advertised address is `redpanda:9092`,
  which the host cannot resolve.
- **Risk:** it adds a second way to run campaigns that Profiles L and C do not share.

### Recommendation

**A**, scoped to a campaign-only override file. It is the cheapest option and reuses tested
code. Its risk applies only to a laptop we control, and only while those campaigns run. If the
socket is a hard no, choose **B** and expect week 3 to slip by about a day.

**Your call:** A, B or C.

---

## 3. Not a decision: F1 needs 2 more system runs

The rules (CLAUDE.md rule 5, PROJECT_PLAN §7.2) require at least 3 runs per point. F1 has 3
runs for each baseline and **1** for the system.

- **Cost:** about 2 h per run at `--search-every 1` (T_run = 117 min), so about 4 h for both.
  The F1 system runs are the only ones that search every step. F5 and any other system F1 runs
  use `--search-every 4` (budget lever 1).
- **Constraint:** the machine runs one campaign at a time. The full queue is:
  - F1 ×2 (≈ 4 h);
  - F2;
  - F5 ×24 runs;
  - F3/F4 once §2 is settled.

  F5's per-run time has not been measured. Timing one F5 run first would tell us whether 24
  runs fit in the time left. If they do not, the fallback is fewer shard counts (e.g. N ∈
  {1, 4, 8}).
- **Suggested order:**
  1. F1 ×2 overnight.
  2. One timed F5 run.
  3. F2.
  4. The rest of F5.
  5. F3/F4 once §2 is decided.

  The paper (M12) can be written in parallel, since it needs no machine time.

---

## 4. Decision: how to report F1's "too good" recall

### The result

| Series | recall@10 (mean over steps) | runs |
|---|---|---|
| system (4 shards × RF 2, hash) | **1.000** (min step 0.9993) | 1 |
| single-node hnswlib | **0.983** (min step 0.956) | 3 |
| rebuild every 64 / 128 / 256 steps | 0.828 / 0.717 / 0.321 | 3 each |

Both use M = 16, efConstruction = 200 and **efSearch = 64**, on the same runbook, the same
queries and the same ground truth.

### Why it matters

The pre-registered F1 prediction (`docs/predictions.md`, signed 2026-10-21) says
`single_node ≥ system`, and that "the sharded system beats single-node (would indicate a
measurement error, not a win)". The week-2 exit check says sharded recall should be "within ±1%
of single-node". A 1.7-point gap breaks the ±1% check. It is under the prediction's "~2 points
is a finding" threshold, but in the direction the prediction ruled out.

### The likely cause, and it was written down in advance

**ADR-003** (accepted 2026-10-21, the same day as the predictions) chose one HNSW graph per
partition. Its Consequences section says:

> Several small graphs, each searched at the same `ef`, explore more of the data than one large
> graph, so the system may match or slightly beat single-node hnswlib in F1. The F1 prediction
> says beating it would mean a measurement error; under this design a small edge is expected
> instead, and the paper reports it as an effect of index granularity.

In numbers:
- In hash mode every query searches all 64 per-partition graphs, each at ef = 64. That is about
  4,096 candidates explored.
- Single-node explores about 64 candidates in one graph.
- The peak live set is about 334k vectors (week-1 notes), so each partition graph holds only
  about 5k live vectors. A search at ef = 64 over 64 graphs of that size is close to exhaustive,
  which fits recall ≈ 1.000.

The extra recall costs CPU. ADR-003 estimates 4–6× the search CPU of one large graph, which
belongs in the F5 discussion.

**What is not verified:** that this mechanism accounts for all of the gap. The predicted
alternative, a measurement error, has not been ruled out by a test. Both series share the
harness's recall code and GT, which makes a one-sided bug less likely but does not rule it out.

### Options

**A. Report it as an index-granularity effect, backed by a control experiment.**
- Run the single-node baseline at higher efSearch (e.g. 256, 512, 1024; about 14 min per run,
  3 runs each, so about 2 h).
- If single-node climbs to about 1.000 as ef grows, the gap is explained by the extra search
  effort, not by measurement. The paper reports an "ef-equivalent" comparison.
- Record in the outcome table: *Prediction contradicted (system > single-node by 1.7 pts);
  ADR-003 anticipated it; the ef sweep confirms it is search effort, not error.*
- Optionally, also run the system at a lower ef (e.g. 16 or 8) to show the two curves meet.
  That costs system time, about 2 h per run at `--search-every 1`, or less at 4.

**B. Report it as an ADR-003 effect with no control run.** This costs nothing, but rests on
an argument a reviewer can fairly push back on. The prediction file explicitly calls this
outcome a measurement-error signal.

**C. Re-tune so the comparison is like for like.** Lower the system's ef until its recall
matches single-node, and report latency at matched recall. This is a cleaner comparison, but
it changes the F1 protocol after seeing data, so it has to be stated as a post-hoc change.

### Recommendation

**A**, single-node sweep only. It is cheap (about 2 h on the baseline harness, with no stack
needed), it directly tests the measurement-error reading, and it turns a contradicted prediction
into a clean finding. The outcome-table entry is written once all 3 system runs exist,
whichever option you pick. The prediction text itself stays untouched (the file is
append-only).

**Your call:** A, B or C, and whether the ±1% week-2 exit check counts as passed with this
explanation.

---

## Summary of what I need from you

1. **Docker socket:**
   - A: mount it, scoped to campaigns. **Recommended.**
   - B: host-side runner (+1–2 days).
   - C: driver on host.
2. **F1 recall reporting:**
   - A: ef sweep control. **Recommended.**
   - B: argument only.
   - C: matched-recall re-tune.

   Also: does the ±1% exit check pass with that explanation?
3. **No decision needed:** can I start the 2 F1 system runs now (≈ 4 h of machine time) and
   work on M12 in parallel?

---

## Decisions (2026-11-05)

1. **Docker socket: A.** The socket is mounted into the driver container only through the
   campaign override `deploy/profiles/single/faults.yaml`, and the driver image now carries the
   docker CLI. The default stack still has no socket.
2. **F1 recall: A.** Run the single-node ef sweep as a control: `single_node.py --ef-search
   {128, 256, 512, 1024}`, 3 runs each. `f1.py` keeps those runs out of the F1 series. It draws
   them as `f1-efsweep` (single-node recall vs efSearch, with the system's recall as a
   reference line). The system-side lower-ef sweep is not run.
   - *Still open:* whether the week-2 ±1% exit check counts as passed with this explanation.
     That is decided once the sweep data exists.
3. **F1 system runs 2 and 3: approved.** They run one after another, each on a fresh cluster
   (`make down clean-volumes up`), at `--search-every 1`.

### Sweep result (2026-11-06, `f1-efsweep`, 3 runs per point, spread ≤ 0.0003)

| single-node efSearch | 64 | 128 | 256 | 512 | 1024 | system @ 64 (1 run) |
|---|---|---|---|---|---|---|
| recall@10, mean over steps | 0.9832 | 0.9962 | 0.9991 | 0.9996 | 0.9996 | 1.0000 |
| p50 / p99 ms (in-process) | 0.43 / 2.9 | 0.78 / 4.7 | 1.38 / 7.5 | 2.48 / 12.0 | 4.39 / 19.0 | 8.8 / 23.6 (via RPC) |

**Reading.** Single-node closes the gap as search effort grows:
- The 1.7-point gap at ef 64 shrinks to 0.08 points at ef 256 and 0.03 points at ef 512–1024.
- It plateaus there at about 0.9996. A large graph with many tombstones has a few hard-to-reach
  neighbours, and 64 small graphs avoid them.

A one-sided measurement error in the system's recall would not make an unchanged single-node
harness converge on the system's number. So the gap is search effort (ADR-003 index
granularity), as anticipated. The outcome-table entry waits for system runs 2 and 3.

### Decision (2026-11-06): week-2 ±1% exit check

**Passed** (owner's call). The system is above single-node, not below it, and the ef sweep shows
the gap is search effort (ADR-003), not a correctness or measurement fault. At ef ≥ 256
single-node is within 0.1 points of the system.
