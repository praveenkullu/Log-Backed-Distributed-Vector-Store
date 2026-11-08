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
