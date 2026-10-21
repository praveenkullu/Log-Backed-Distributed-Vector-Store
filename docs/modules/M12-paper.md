# M12 — Paper, README, demo

**Tier 4 · depends on M11 · Both tracks · Weeks 3–9**

## Purpose

The deliverables a reader actually sees. Priorities for this project are **portfolio piece > grade >
publishable paper**, so the README and the demo are first-class deliverables with their own
milestones — not an afterthought written in week 9.

Audience for the portfolio half: infrastructure engineers at companies like Redpanda, Cockroach
Labs, Temporal and Aiven. They will read the README, run `make demo`, and skim the figures. That is
the whole evaluation for that audience, and it happens in about four minutes.

## Owned paths

```
README.md
paper/            (everything except paper/figures/, which M11 generates)
scripts/reproduce.sh
scripts/demo.sh
docs/weekly-notes/
docs/machine-schedule.md
```

## Writing budget (hold this line)

**About one day per week, per person, from week 3 onward.** The final week is mostly writing. A paper
written in week 9 from unlabelled figures is the standard way this kind of project loses a grade it
had already earned.

- **Track A owns:** Design, Implementation.
- **Track B owns:** Intro, Background, Related Work, Evaluation.
- **Both review everything.**

## README (the portfolio deliverable)

Order matters — write it in this order:

1. **One sentence:** "search stays accurate while data changes and machines fail."
2. **F1 immediately** — the flat line against the sawtooth. The figure before the prose.
3. **`make demo`** — ingest → kill a shard → show coverage metadata → recover → recall restored.
   Under two minutes, recorded as a GIF or short video, and runnable by a stranger from a clean
   clone.
4. Architecture diagram, the design decisions that are actually interesting (log as source of truth,
   replicas as independent log consumers, hash vs. centroid placement, the degraded-results
   contract), then how to run it, then the measured results.
5. **Future work** — where the deliberately-cut items live: consistency-level spectrum, re-embedding
   demo, Qdrant comparison, shard splitting. Naming them as future work shows they were considered
   rather than missed.

**v1 in week 7, final in week 9.** Publish the evaluation data and `reproduce.sh` separately from
the code.

## Paper outline

1. **Intro** — lead with the *distributed store*. The index is a cache of an expensive computation;
   agent memory is motivation only, never the subject.
2. **Background** — ANN, the HNSW update problem, the rebuild sawtooth.
3. **Related work** — FreshDiskANN, SPFresh, LSM-VEC, IP-DiskANN, UBIS, BatANN; Kreps "The Log",
   DDIA ch. 11, Dynamo. Position the work as *distributed layer*, explicitly not another
   single-node streaming index.
4. **Design** — log and virtual partitions; hash vs. centroid placement; replicas as state machines
   fed by the log; the two freshness definitions; the degraded-coverage contract.
5. **Implementation** — Go/gRPC, the binding decision (cite ADR-001), Redpanda,
   profile-agnostic deployment.
6. **Evaluation** — F1–F5 (F6 if it shipped), **naming the profile per figure**, and
   **pre-registered predictions vs. actual results** from `docs/predictions.md`. That contrast is
   the most defensible thing in the paper; most papers cannot offer it.
7. **Limitations** — hardware per profile, slice sizes, no live SPFresh/FreshDiskANN comparison.
8. **Conclusion.**

## Abstract checklist (verify mechanically, in week 9)

All six keywords must appear **verbatim** in the title or abstract:

1. approximate nearest neighbor search
2. distributed vector search
3. streaming index updates
4. index freshness
5. **shard rebalancing** — ⚠ keep **only if F6 shipped**; otherwise replace with
   *partition placement*
6. fault tolerance

Also required:
- The **host setup is named** — e.g. "4 shard nodes on commodity machines over a LAN" or
  "N simulated nodes on one host".
- **"Novel curve" is claimed only for the centroid-placement result in F4**, and only after a
  citation check confirms no prior curve in the BatANN, SPFresh or Big ANN reports.

Write the keyword check as a script (`grep -ic` over the abstract) rather than trusting a reading
of it at 1am on submission day.

## `scripts/reproduce.sh`

`scripts/reproduce.sh --profile <p>` regenerates every figure available on that profile **from a
clean clone**. It calls M6 (`make up`), M7 (fetch), M9 (driver), M10 (faults) and M11 (plots). Every
figure in the paper comes from this script — that is the week-8 exit check, and it is also the thing
that makes the repository credible to the portfolio audience.

## `docs/weekly-notes/`

One short note per week: what shipped, what each exit check said, and every decision taken. This is
the contingency mechanism for "one teammate unavailable for about a week" — combined with the ADRs,
it keeps either person able to run either track.

Also record, as they happen: the week-2 tail-buffer decision, `T_run` and the runtime budget, the
capacity measurements per machine, and the week-6 F6 go/no-go.

## Cut order (if the schedule slips)

Fixed in advance so it is not debated under pressure:
**F6 → F5 larger configurations → the F2 buffer variant.** The writing budget is never cut.

## Done criteria

- [ ] README v1 in week 7 with F1 at the top; final in week 9.
- [ ] `make demo` works from a clean clone and is recorded.
- [ ] `scripts/reproduce.sh --profile single` regenerates every Profile-S figure from scratch.
- [ ] Paper sections drafted on schedule: intro + background (week 3), design + implementation
      (week 7), evaluation (week 8), related work + limitations + abstract (week 9).
- [ ] Every figure caption names its profile and hardware.
- [ ] `docs/predictions.md`'s Outcome table filled in, including every prediction that was wrong.
- [ ] Abstract keyword check passes mechanically; keyword 5 matches whether F6 actually shipped.
- [ ] Weekly notes exist for all nine weeks.
- [ ] Code frozen and release tagged.

## Out of scope

Generating figures (M11 — you consume `paper/figures/`) and all application code.
