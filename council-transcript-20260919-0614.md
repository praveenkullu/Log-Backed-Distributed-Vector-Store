# LLM Council Transcript — PROJECT_PLAN.md
**Date:** 2026-09-19 06:14
**Original request:** "council this plan in the file PROJECT_PLAN.md"

## Framed question
Should the team commit to the 9-week plan in PROJECT_PLAN.md? What should change before work starts?

The advisors had this context:
- Team of 2, 9 weeks, one laptop.
- MCS7033 systems project with a graded paper.
- Priorities, in order: portfolio, grade, paper.

The Outsider saw only PROJECT_PLAN.md. The other four advisors also read PROJECT_CONTEXT.md.

# Advisor responses (anonymized as shown to reviewers)

**Response A:**

Commit to it. The shape is executable: the must-ship list is clear, the degradation path is real, and the Friday integration point is the best line in the plan. What's wrong is how much lands in specific weeks, and one test that nobody can run on day 1.

What to fix before Monday:

1. **The spike costs too much.** Three days from both people is 6 person-days on a binding choice. Start with the sidecar, since `pip install hnswlib` has no risk. Give one person 1 day to try the cgo shim; hnswlib is header-only, so the shim is about 150 lines. If it isn't built and benchmarked by Tuesday night, drop it. Meanwhile the other person gets Redpanda running and the hello-world round trip working.
2. **Move replication to week 3.** In this design a replica is just another container in its own consumer group, so it's one line of Compose config, not a phase. Week 5 then only has kill/restart, replay and checkpointing, which are the real work.
3. **Build the baseline and the Figure 1 sawtooth in week 2, in plain Python.** hnswlib plus a delta index plus a rebuild needs no Go. You get a real figure early. It's also the README headline, so it shouldn't wait on Track A.
4. **Track B's week 2 is overloaded.** It has four runbook adaptations, per-step ground truth and the driver. Use the 1M slice only until week 6, and compute ground truth for the larger slices in the background.
5. **Measure the laptop on day 1.** Check RAM, cores and disk, and write down the largest configuration that fits. 8 shards × RF=2 at 10M is 16 index containers plus Redpanda, and it almost certainly won't fit. Know the real ceiling now, not in week 7.
6. **Size deletes before week 2.** With `allow_replace_deleted`, `max_elements` is where the runbook's memory-limit behaviour breaks. Set it from the runbook's peak live set.
7. **Cut semantic placement from the stretch list and keep rebalancing.** One stretch goal is a real go/no-go decision. Two means neither gets finished.

Monday morning: `git init`, measure the laptop, bring up Redpanda in Compose, `pip install hnswlib` and load 1M SIFT, and start the cgo shim with a Tuesday deadline.

---

**Response B:**

The biggest problem is that the plan contradicts itself. It names three contributions, and the first is "(a) the placement and rebalancing policy". Then the scope section makes rebalancing a stretch goal and placement plain fixed hashing. If the stretch goal slips, contribution (a) is "we hashed IDs across 64 partitions". A grader reading the introduction will look for (a) in the results and won't find it. **Fix:** either rewrite the contributions as freshness, recovery and degraded coverage, or make rebalancing must-ship. Don't promise it and then drop it.

**The document depends on a file I couldn't read.** It cites "§2", "§4", "§8", "§11" and "§12" of PROJECT_CONTEXT.md, and it says "check that all six keywords appear" without listing them. "Lead with the distributed data store, not with agents" is the first time agents are mentioned anywhere. A teammate, a TA or you in week 7 can't check any of this. Paste those constraints in word for word.

**The figure numbers disagree.** The week table has Figure 2 as recovery and Figure 3 as recall vs. availability. The §5 table has F2 as freshness and F3 as recovery. Week 7 calls scaling "Figure 4", but §5 lists it as F5. With two tracks, someone will plot the wrong experiment.

**Terms that aren't explained:** HNSW, the "sawtooth", BigANN "runbook", "virtual partitions (Dynamo vocabulary)", "retrievability freshness". A hiring manager skimming the README won't know what problem this solves or who would use it. The plan says the README leads with the recall-over-time figure, but that figure means nothing without a first sentence like "search stays accurate while data changes and machines fail."

**"Distributed" on one laptop.** This is the first objection a sceptical reader will raise, and the plan only answers it in Limitations. Put it in the abstract ("N simulated nodes on one host, pinned cores") before the reader thinks of it.

**"Novel curve" (F4).** That's a strong word to leave unsupported in a plan built on published systems. Either cite why nobody has plotted this, or soften it.

---

**Response C:**

**Fatal flaw: in the must-ship scope, each of the three contributions is either predictable, missing, or already known.**

1. **F4, the "novel curve", is y = x.** Under hash placement, true neighbours are uniformly distributed across shards, so with a fraction f of shards reachable, recall@k ≈ f. A reviewer can derive that on a napkin. The curve only gets interesting under semantic placement, which is a stretch goal.
2. **Contribution (a) doesn't ship.** Placement and rebalancing are both stretch goals, yet "shard rebalancing" is a required keyword and the abstract says shards "split and migrate". Splitting isn't in the plan at all. Fix: make centroid placement must-ship; it's roughly a day of producer-side work (partition = nearest centroid). Drop live migration unless it comes for free.
3. **F2 may measure an empty buffer.** hnswlib inserts take well under a millisecond, so the tail buffer only matters if inserts are the bottleneck, and they probably aren't. The real delay is producer → Redpanda → consumer, which the buffer doesn't bound. Show in week 2 that the buffer actually fills before building the freshness story on it.
4. **F1 is rigged by construction.** The flat line against the sawtooth comes from hnswlib's incremental inserts, not from anything distributed, and the team builds the straw-man baseline itself. Add a single-node hnswlib baseline on the same runbook, so the distributed layer's cost or benefit is isolated rather than credited to the design.
5. **F5 scaling on one laptop will likely come out negative.** 8 shards × 2 replicas is 16 index processes plus Redpanda, all competing for the same cores, so QPS will be flat or fall. Reframe F5 as fan-out cost vs. shard count at fixed cores, and say so openly.
6. **Evaluation runtime isn't budgeted, and it's missing from the risk table.** 1,280 runbook steps, each with a 10k-query search pass, at ~1k QPS through gRPC in Docker is about 7 hours per run. The plan wants 3 runs per point across many configurations. Time one full run in week 2 and shrink the runbook to fit.
7. **Track B is overloaded.** It has ground truth, the baseline, the driver, faults, plots and the whole paper, and it can't measure anything until Track A delivers. Move the baseline to Track A.

---

**Response D:**

The plan is solid, but it undersells itself. The architecture gives you three near-free wins, and the plan treats them as stretch goals or leaves them out.

1. **Semantic placement is the headline result, not a stretch goal.** Under hash placement, F4 (recall vs. fraction of shards reachable) is a near-straight line: lose 1/N of the shards and you lose about 1/N of the top-k. That's honest, but a grader can predict it. The interesting curve comes from centroid placement, where losing a shard costs either almost nothing or almost everything, depending on whether the query's neighbourhood lives there. That contrast is the "placement policy" contribution. The runbook's 64 clusters line up with P=64 partitions, so centroid routing is a lookup table. Move it to weeks 4–5.
2. **Rebalancing is already mostly built.** The plan itself says migration uses the same mechanism as recovery. Once replay works in week 5, moving one partition is a placement-map version bump plus a replay on the new owner. F6 (recall during migration) measures what the context doc calls "not studied in recall cost". Commit to a minimal F6: move one partition while serving.
3. **Offset tokens give you a consistency spectrum almost for free.** Frame `min_offset` as named levels: eventual, bounded-staleness, read-your-writes, and "strong" (wait for applied ≥ head). Put the cost of each in one table. "Consistency levels for similarity search" is a line infrastructure engineers at Redpanda and Cockroach will remember, and they're the portfolio audience.

**An adjacent demo for the README:** because the log is the source of truth, **re-embedding migration** comes for free. Replay the log through a new embedding model into a shadow index, then cut over. Every production vector deployment has this pain, and a 30-second demo is worth more than a fourth scaling plot.

**Also:** make `faults.py` and the recall-vs-coverage harness system-agnostic, and point it once at Qdrant in Docker. One external data point turns your "novel curve" into a benchmark other people can reuse.

**Change before starting:** reserve week 7 for placement plus F6, not "stretch or scaling". Scaling (F5) can run in parallel on Track B.

---

**Response E:**

Asking "is this the right 9-week schedule?" is the wrong question. What matters is whether the must-ship scope produces any result you couldn't draw on a whiteboard before starting. Mostly it doesn't.

Take the claimed contributions under must-ship scope:

- **(a) Placement:** fixed hash placement is textbook Dynamo, so this contribution is empty until the stretch goals.
- **(c) Recall vs. shards reachable:** under hash placement, a query's true neighbours are spread uniformly across shards. With a fraction f of shards down, expected recall is about 1 − f, a straight line you can derive in one paragraph. The context file calls this "the most novel figure in the paper", but under hash placement it's arithmetic. It only gets interesting under semantic placement, where losing one shard can wipe out every neighbour for some queries and none for others. That's exactly the part the plan marks as stretch.
- **Recovery time from full replay:** this is roughly index size divided by hnswlib insert throughput, a line you can predict from the week-1 spike numbers. Checkpoint+tail is the only part that isn't predictable.
- **(b) Freshness:** the tail buffer plus brute-force scan is structurally the same as the baseline's delta index. "Inclusion freshness" holds by construction. Only *retrievability* freshness is an open measurement.

So the plan builds a lot of machinery that confirms predictions without testing any.

What to change:

1. **Pre-register on day 1.** Sketch the expected shape of F1–F5 before writing code. Any figure you can confidently predict is a demo, not a finding; put the effort into the ones you can't.
2. **Make semantic placement must-ship, in week 4.** The virtual-partition design makes it cheap: k-means on a sample, then map centroids to partitions. It gives F4 real content: fan-out cost against availability risk, which is a real design decision you'd have to justify. The BigANN runbook inserts cluster by cluster, which gives you a hotspot and drift experiment for free.
3. **Keep rebalancing as the stretch goal.** It isn't where the contribution lives.
4. **Make retrievability freshness the headline for (b).** Drop inclusion freshness as a finding, since it's true by definition.
5. **Shrink F5 (scaling).** On one laptop it measures core contention, not distribution. Keep it thin and label it honestly.

The schedule is fine; what each figure is supposed to show is not.

---

# Anonymization mapping (revealed)
A = The Executor · B = The Outsider · C = The Contrarian · D = The Expansionist · E = The First Principles Thinker

---

# Peer reviews

**Reviewer 1:**
1. **Strongest: C.** It is the only response that works through all three claimed contributions with concrete math anyone can check:
   - F4's recall ≈ f can be derived by hand.
   - F2's tail buffer probably never fills, because hnswlib inserts take under a millisecond while network and consumer latency are far larger.
   - F1's baseline is a straw man by construction.

   It also adds a real operational risk that the plan's own risk table misses: a back-of-envelope runtime budget of roughly 7 hours per run (1,280 runbook steps × 10k queries), times 3 runs, which could blow the whole schedule. E makes a similar argument that the results are predictable, but it stops at the diagnosis. C pairs each diagnosis with a specific, cheap fix: a single-node baseline, timing one full run in week 2, and moving the baseline to Track A.
2. **Biggest blind spot: B.** It is entirely about document hygiene (mismatched figure numbers, undefined terms, the missing PROJECT_CONTEXT.md citation, the unexplained "novel curve" claim). It never asks whether the plan's science holds up. It flags the same "novel curve" phrase that C and E show is mathematically empty, but treats it as a citation problem rather than a problem of substance. It would pass a plan that ships three predictable figures as long as the prose was consistent.
3. **All five missed:** none of them checked whether the plan's paper-heavy split actually serves the team's stated priorities (portfolio piece first, then grade, then paper). Track B works on the paper and evaluation from week 1, and the plan includes a full LaTeX outline and a related-work review. Nobody asks whether a 2-person team optimising for portfolio impact should spend this much effort on paper mechanics rather than on a demoable, deployable artefact, which is the actual portfolio piece.

**Reviewer 2:**
1. **Strongest: E.** It reframes the real question as "does the must-ship scope produce any result that couldn't be predicted?" It then shows that hash placement for (a), recovery time for (c), and inclusion freshness can all be derived in advance, leaving retrievability freshness as the only genuine finding. C makes similar points and adds sharper technical critiques (the straw-man baseline, laptop contention, the 7-hour runtime budget), but doesn't unify them into one thesis as cleanly. E's fixes are also the most actionable: pre-register the predicted figure shapes, make semantic placement must-ship, and keep rebalancing as a stretch goal.
2. **Biggest blind spot: A.** It takes the plan's contributions at face value and optimises scheduling and logistics (spike cost, replication timing, laptop sizing). It never asks whether the must-ship scope produces a real result, so it misses that F4, F1 and F3 are largely predictable, which is the central finding of C, D and E. Its "commit to it" verdict rests on an unexamined premise.
3. **All five missed:**
   - None read PROJECT_CONTEXT.md to check B's claim that the plan's section numbers and keywords are inconsistent, or that the "agents" reference is unexplained. They either trusted B or ignored the point.
   - None discussed the grading risk if a grader works out on the spot that the "novel curve" is trivial.
   - None treated team-of-two burnout or a single point of failure as a risk separate from scope: there is one laptop, and one person falling ill stalls both tracks.

**Reviewer 3:**
1. **Strongest: E.** It goes straight to the real issue: the must-ship scope produces predictable results, not findings. F1, F3 and F4 (recovery, and recall against availability) can all be derived on paper. E turns this into a concrete, minimal fix:
   - make semantic placement must-ship, which is cheap given the virtual-partition design already in place
   - drop inclusion freshness as a "finding", since it holds by construction
   - pre-register the expected curves on day 1, to separate demos from tests

   It is the only response that ties its critique to what actually earns a grade or a paper, which is novel results. C makes the same core observation but spends more effort cataloguing problems (7 items) instead of picking the one high-leverage change, as D and E do.
2. **Biggest blind spot: A.** It is pure execution and scheduling advice (spike sequencing, week reallocation, laptop sizing) and never questions whether the must-ship scope produces a contribution at all. It treats the plan's figures and contributions as given and optimises the calendar around them. B, C, D and E all independently show that F1, F3 and F4 under the must-ship scope are predictable or rigged. A team following only A's advice would ship on time with a weak paper.
3. **All five missed:**
   - The plan relies on PROJECT_CONTEXT.md (it cites §2, §4, §6, §8, §11 and §12) but never includes its content, and the six keywords required in the abstract are never listed. B mentions this only as one bullet among many, not as a risk that could block submission.
   - None of the five dealt concretely with contention on the single laptop. The plan's own risk table (§7) flags RAM and core limits, but no response proposes a fallback dataset size or shard count if 8 shards × RF2 at 10M doesn't fit. A says to measure it; nobody says what to do if the measurement fails.

**Reviewer 4:**
1. **Strongest: C.** It is the only response that attacks all three claimed contributions with derivable math (F4 ≈ f is a napkin proof). It also:
   - catches a real measurement flaw: F2's buffer may never fill, because the producer → Redpanda → consumer path dominates, not insert latency
   - calls out the self-serving baseline in F1
   - adds a concrete risk nobody else quantifies: about 7 hours per evaluation run, times 3 runs, times many configurations

   E makes the same "predictable results" point but stays qualitative. C's arithmetic and its fix for Track B overload (move the baseline to Track A) are more actionable.
2. **Biggest blind spot: A.** It is the most execution-focused response (spike costs, laptop capacity, reshuffling weeks), but it never asks whether the must-ship results are worth reporting. It takes the three contributions at face value, while C, D and E show independently that (a) and (c) are algebraically predictable under hash placement. A would ship a project that runs cleanly and on schedule while its core "novel curve" is y = x, and that is the real grading and portfolio risk.
3. **All five missed:**
   - Nobody treats the paper as a deliverable that competes with the code for two people's time over 9 weeks. No one budgets writing time, notes that the plan's own risk table already rates "stretch goal eats writing time" as MED, or asks who writes the paper while the other codes.
   - I confirmed the figure-numbering bug B points out: the week-6 row of the week table (line 160) calls Figure 3 recall vs. availability, while the §5 figure table (line 176) has F3 as recovery time. F2 and F3 are swapped between sections. No response proposes an actual fix beyond "reconcile it". None checks whether the team has the bandwidth for that alongside every other week-1 fix being demanded at the same time.

**Reviewer 5:**
1. **Strongest: C.** It combines E's core insight (the three contributions are predictable, not findings) with concrete technical critiques that can be tested:
   - F2's tail buffer probably never fills before insertion, so the cost of freshness is never actually measured.
   - F1's baseline is a straw man the team controls.
   - The runtime budget is real: 1,280 runbook steps, about 7 hours per run, and 3 runs per configuration. The plan's risk table leaves this out entirely.

   Every point ends in an actionable fix, and the runtime arithmetic is the most concrete, checkable claim in any of the five responses.
2. **Biggest blind spot: A.** It takes the plan's contributions at face value and optimises scheduling and logistics (spike sequencing, laptop sizing, delete limits). It never asks whether the must-ship scope produces a real result. It is the only response that misses that F4 (recall vs. availability) is a straight line under hash placement, a flaw that B, C, D and E converged on independently.
3. **All five missed:**
   - "One laptop" is also one shared development machine for two people, not only a compute ceiling. That limits how far Track A and Track B can really work in parallel: someone has to decide who gets the laptop when.
   - None discussed the paper's grading rubric or any requirement to show each person's individual contribution in a two-person team.
   - None planned for one teammate being unavailable for part of the 9 weeks, a real risk with two people and one shared machine.

   I checked B's figure-numbering claim against PROJECT_PLAN.md and it is real. The week table calls recovery "Figure 2" and scaling "Figure 4", while §5's table has F2 = freshness, F3 = recovery and F5 = scaling.

---

# Chairman synthesis

## Where the Council Agrees
Four of the five advisors reached the same conclusion on their own: under the must-ship scope, the claimed contributions are thin or missing.

- **F4 is arithmetic, not a finding.** With hash placement, a query's true neighbours are spread evenly across shards. So recall ≈ (fraction of shards reachable) × (per-shard recall), which is a straight line. The chairman checked this and it holds.
- **Contribution (a) doesn't ship.** Placement and rebalancing are both stretch goals. Yet "shard rebalancing" is one of the six required keywords, and shard splitting appears nowhere in the plan.
- **F5 (scaling) on one laptop measures core contention, not distribution.** Shrink it and label it honestly.
- **Track B is overloaded.** Build the baseline earlier, or move it to Track A.

## Where the Council Clashes
- **Commit as-is, or re-scope first?** The Executor says commit and fix the calendar. The other four say the calendar is fine but the figures are empty. Both are true, so fix the content first, then the calendar.
- **What to promote to must-ship.**
  - First Principles and the Contrarian: promote semantic placement, and keep rebalancing as a stretch goal.
  - The Expansionist: promote both, and add consistency levels, a re-embedding demo, and a Qdrant comparison.
  - Verdict: promote semantic placement. Keep one stretch goal: moving a single partition while the system serves queries. The Expansionist's other extras are scope creep for two people.
- **Freshness.** Inclusion freshness holds by construction, and the tail buffer may never fill. Both points lead to the same fix: make retrievability freshness the headline.

## Blind Spots the Council Caught
- **Figure numbering is inconsistent** between the week table and §5 (the chairman verified this). The freshness figure also has no week milestone.
- **The evaluation's runtime is unbudgeted.** 1,280 steps × 2 search passes × 10k queries at about 1k QPS ≈ 7.1 hours per run.
- **The F1 baseline is a straw man.** Add a single-node hnswlib baseline.
- **The plan doesn't serve the stated priorities.** Portfolio comes first, but the plan is weighted toward the paper. Other gaps:
  - one laptop shared by two developers
  - no fallback configuration if the day-1 capacity check fails
  - no writing time budgeted
  - no contingency if a teammate is unavailable

## The Recommendation
Commit to the 9-week structure, but not to the current must-ship scope. Make these edits:

1. **Rewrite the contributions:**
   - (a) placement policy: hash vs. centroid, trading fan-out against availability risk
   - (b) retrievability freshness
   - (c) recovery (checkpoint+tail vs. full replay), plus what degraded coverage means
2. **Centroid placement becomes must-ship in week 4.** Map runbook clusters to the 64 partitions. F4 then compares hash vs. centroid.
3. **Keep one stretch goal:** moving a single partition while serving (F6). If it doesn't ship, soften the "shard rebalancing" keyword.
4. **Pre-register the predicted shape of every figure on day 1.**
5. **Add a single-node hnswlib baseline to F1.**
6. **Prove in week 2 that the tail buffer fills.** If it doesn't, reframe F2 around end-to-end log lag.
7. **Time one full runbook run in week 2.** Add runtime to the risk table and shrink the runbook to fit.
8. **Measure the laptop on day 1.** Write a fallback ladder: slice size first, then shard count, then replication factor.
9. **Apply the Executor's schedule fixes:**
   - spike capped at 1 person-day
   - replication in week 3
   - Python baseline in week 2
   - 1M slice until week 6
   - `max_elements` sized for deletes
10. **Reconcile the figure numbering.** Paste the six keywords and the context constraints into the plan itself.
11. **Reframe F5 as fan-out cost at fixed cores.** State "one host, N simulated nodes, pinned cores" in the abstract.
12. **Budget writing time.** Schedule who uses the laptop when.

## The One Thing to Do First
Before any code, spend one hour writing the predicted curve for each figure, F1–F6. Then rewrite the contributions section around the curves you couldn't predict.

POSITIONS:
The Executor | commit, fix schedule | partial
The Outsider | fix document consistency | partial
The Contrarian | results predictable, fix evaluation | yes
The Expansionist | promote placement, add extras | partial
The First Principles Thinker | promote semantic placement, pre-register | yes
