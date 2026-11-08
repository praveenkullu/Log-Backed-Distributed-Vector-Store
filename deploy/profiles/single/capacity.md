# Profile S capacity (scripts/capacity.sh, 2026-11-08, commit 49816c9)

Host: one laptop, 8 cores, 15.3 GiB RAM, SSD, Linux 6.12, Docker 29.7. Each row loads the 1M SIFT
slice into a fresh cluster (RF 2, 64 partitions, hash) and samples `docker stats` once every
replica has applied it. Raw runs: `results/capacity-single-20261108t*` (not committed).

| Shards | Load to applied | Shard (each) | Sidecar (each) | Broker | Stack total |
|---|---|---|---|---|---|
| 1 | 900 s | 66–100 MiB | 1010 MiB | 667 MiB | 2.8 GiB |
| 2 | 351 s | 73–103 MiB | 521–524 MiB | 664 MiB | 3.1 GiB |
| 4 | 128 s | 76–102 MiB | 270–273 MiB | 644 MiB | 3.4 GiB |

Limits: shard 256 MiB, sidecar 1.5 GiB, broker 1.5 GiB, router 256 MiB. The sum of the limits
for 4 shards (15.8 GiB) is above the host's RAM. That is fine, because limits are ceilings, not
reservations, and measured use is 3.4 GiB. `scripts/preflight.sh` checks available RAM against
the measured figure + 25% and only warns about the limit sum.

**Decision:** Profile S runs every figure at 1M vectors and up to 8 shards (F5). No step of the
capacity ladder (PROJECT_PLAN §8) is needed. A sidecar holding 1M vectors uses 1010 MiB of its
1.5 GiB limit, so the slice could grow to about 1.4M per sidecar before `VS_INDEX_MAX_ELEMENTS`
(1.5M) or the memory limit binds.

The first attempt at the 1-shard row found ADR-009. A replica owning all 64 partitions was
OOM-killed during backlog replay and crash-looped. With the bounded fetch, shard memory stays
under 125 MiB in every row.
