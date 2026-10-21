# ADR-002 — The hnswlib sidecar is its own service, addressed by name

**Status:** Accepted · **Date:** 2026-10-21 · **Decider:** project owner
**Changes:** Contract 3 (`VS_SIDECAR_ADDR` default). Contract version v1 → **v1.1**.

## Context

Contract 3 defaulted `VS_SIDECAR_ADDR` to `localhost:50100` ("co-located by design"), while
Contract 4 names a separate service `sidecar-{i}-r{j}`. Both cannot hold at once: under
`docker stack deploy`, two services never share a network namespace, so a shard could not reach
a sidecar on `localhost`. The default also broke the project rule against `localhost` in code.

## Options

1. **Separate service, addressed by name.** One extra hop on the overlay network (about 0.1 ms
   on one host). Keeps one process per container and the frozen service names.
2. **Same container.** The shard image runs both the Go binary and the Python sidecar, so
   `localhost` works. Bigger image, two processes to supervise, and `sidecar-{i}-r{j}` disappears
   from Contract 4.

## Decision

Option 1. `VS_SIDECAR_ADDR` now defaults to empty, which `internal/config` resolves to
`sidecar-{i}-r{j}:50100` from `VS_SHARD_ID` and `VS_REPLICA_ID`. An explicit value still wins
(`make sidecar-up` development sets it to a local address). `config.Dump()` records the
resolved address.

M6 places `sidecar-{i}-r{j}` on the same node as `shard-{i}-r{j}` with the same
`node.labels` constraint, so the hop never crosses machines.

## Consequences

- The sidecar hop is inside every shard search. F5's fan-out latency includes it; the paper's
  implementation section says so.
- M1's client must retry connecting, like every other service, because the two containers start
  in no fixed order.
