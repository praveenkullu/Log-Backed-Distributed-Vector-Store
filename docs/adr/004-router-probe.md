# ADR-004 — `VS_ROUTER_PROBE`: partitions probed per query in centroid mode

**Status:** Accepted · **Date:** 2026-10-21 · **Decider:** Claude, under the owner's delegation
**Changes:** adds one key to Contract 3. Contract version v1.2 → **v1.3**.

## Context

In centroid mode the router sends a query only to the partitions whose centroids are nearest
the query. The M5 brief requires that number ("probe") to be configurable and recorded, because
it is an F5 axis (fewer probes = fewer shards touched = lower recall). Contract 3 had no key for
it, and keys are never invented inline (ADR-000 rule 4).

## Decision

Add `VS_ROUTER_PROBE`, default `8`, read by M5 and recorded by `config.Dump()` in every manifest.
It must be between 1 and `VS_PARTITIONS`. Hash mode ignores it and always queries every shard.

## Also decided: a stale replica says so

`Shard.Search` returns `UNAVAILABLE` both when the replica is down (transport errors) and when
its applied offset is below `min_offset`. The router must tell them apart: a down shard is
missing coverage, while a shard whose replicas are all stale makes the whole query
`UNAVAILABLE` (Contract 1). So the staleness error carries a `google.rpc.ErrorInfo` detail with
`reason = "STALE_REPLICA"`, `domain = "vectorstore.v1"` and metadata `applied_offset`.

## Also decided: no TTL cache for applied offsets

The brief suggested caching `AppliedOffset` with a short TTL for replica selection, which would
need another timing key. Instead the router learns each replica's applied offset from the
`applied_offset` field that every `ShardSearchResponse` already carries, and tries the next
replica when one answers `UNAVAILABLE`. Selection costs no extra RPCs and needs no new key.
