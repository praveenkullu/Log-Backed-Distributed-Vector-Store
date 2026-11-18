# ADR-009 — Bounded log fetch: `VS_CONSUMER_FETCH_MAX_BYTES`

**Status:** Accepted · **Date:** 2026-11-08 · **Decider:** the owner, on Claude's brief
**Changes:** Contract 3 gains `VS_CONSUMER_FETCH_MAX_BYTES` (default `8388608`, range
[1 MiB, 2^31 − 1]). Contract v1.4 → **v1.5**. No RPC, results field or log-record change.

## Context

The first `scripts/capacity.sh` run (M6) loaded 1M vectors into a single shard (one shard owns all
64 partitions, RF 2) and then waited for the replicas to apply them. They never did. Both
replicas were killed by the kernel's memory-cgroup OOM killer at their 256 MiB limit
(`Killed process (shard) anon-rss:246976kB`), restarted, began a full replay from offset 0 (there
was no checkpoint yet), and were killed again: 44 restarts in an hour, with nothing applied.

The consumer used franz-go's defaults: up to 50 MB per fetch response (1 MiB per partition) and
fetches issued in the background while the previous one is being applied. A replica owning 64
partitions behind a large backlog therefore holds about 50 MB of record payload per fetch, plus the
decoded copies and Go's GC headroom, which is more than the shard's limit. With four shards
(16 partitions each, at most about 16 MB per fetch), the same replay fits, which is why F3's
990k full-replay runs never hit it. Every live-ingest run (F1, F2, F5) kept the backlog near zero.

Rule 4 (every limit comes from `internal/config`) means the bound must be a config key.

## Decision

1. New key `VS_CONSUMER_FETCH_MAX_BYTES`, owned by M3, default 8 MiB: the most bytes one fetch
   may return across all of a replica's partitions.
2. `consumer.NewKafkaSource` takes it and sets `kgo.FetchMaxBytes` to it, `kgo.FetchMaxPartitionBytes`
   to min(1 MiB, it) (franz-go's default when the total allows), and `kgo.MaxConcurrentFetches(1)`.
3. `TestKafkaSourceFetchBounds` checks that the options reach the client; `TestConsumerFetchMax`
   checks the default and the range.

8 MiB holds about 16k SIFT records, which is far more than one `AddBatch` (`VS_INSERT_BATCH_SIZE`
= 100), so ingest stays bound by the sidecar, not by fetch size.

## Consequences

- The figures in `paper/figures/` before this ADR were measured with the unbounded fetch. The
  `scripts/reproduce.sh` run that follows regenerates every figure on the bounded one, so the
  paper's figures and the code agree. Live-ingest runs never had more than about one fetch of
  backlog, so no figure is expected to move beyond run-to-run noise. If one does, that is reported.
- A shard that falls far behind now catches up at a bounded memory cost instead of crash-looping.

## Amendment (2026-11-17): two concurrent fetches

The reproduce run on this ADR (2026-11-08 to 11-10) moved one figure beyond noise. F1, F2, F4
and F5 at N ≤ 4 stayed within run-to-run noise. In F3, full replay became about 20–23% slower
at 100k vectors and above (for example 204 s → 251 s), with non-overlapping min–max bars, while
checkpoint-plus-tail replay stayed at 4–9 s. The cause is `MaxConcurrentFetches(1)`: franz-go
counts a fetch that has been buffered but not yet polled against the limit, so no new fetch was
issued while the previous one was being applied, and fetching and applying alternated.

The owner chose to tune and re-run rather than report the slowdown. Decision 2 becomes
`kgo.MaxConcurrentFetches(2)`: the next fetch is in flight while the previous one is applied.
Peak buffered payload is 2 × `VS_CONSUMER_FETCH_MAX_BYTES` (16 MiB at the default), which is
still far below the ~50 MB that caused the OOM. It stays a constant in `internal/consumer`, as
the 1 was, so no config key is added and the contract stays at v1.5. `TestKafkaSourceFetchBounds`
now expects 2.

Result (2026-11-18, commit e0cfa3e). The 1-shard `scripts/capacity.sh` case (the original OOM)
loaded 1M vectors in 959 s with both shard replicas at 66–82 MiB of 256 MiB and no OOM kill. The
F3 re-run (24 runs, `reproduce.sh --only f3`) recovered most of the slowdown. Full replay medians
at 8.75k/27.5k/102.5k/250k vectors were 5.8/13.9/70.9/215.5 s, against 5.2/13.6/68.4/204.4 s
unbounded and 5.6/15.8/82.2/251.1 s with one fetch. At 250k the min–max range (202–218 s) now
overlaps the unbounded one. Checkpoint plus tail stayed at 5.0–8.9 s. The crossover is ≈16.4k
vectors (unbounded ≈18.9k). It moves this much because the checkpoint line is flat noise, so the
crossover is only meaningful to a few thousand vectors. The one-fetch runs are archived outside
the repo, in `reproduce-f3-maxfetch1-20261109/`.
