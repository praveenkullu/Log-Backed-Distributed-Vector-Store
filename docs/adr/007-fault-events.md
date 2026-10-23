# ADR-007 — Results schema: `noop` fault backend and the `params.action` convention in `events.jsonl`

**Status:** Accepted · **Date:** 2026-10-22 · **Decider:** Claude, under the owner's delegation
**Changes:** `docs/results-schema.md`, `events.jsonl` (`backend` enum; `params` convention).

## Context

M10's interface has ten methods but `events.jsonl` has seven `kind`s (`kill | restart | pause |
partition | delay | move_partition | note`), and the `backend` enum lists only `docker_local`,
`docker_swarm` and `netem`. The brief also requires a `noop` backend whose events must be
schema-valid so the harness can be tested without Docker, and `stop`, `heal` and `clear_delay`
have no `kind` of their own.

## Decision

1. `backend` gains **`noop`**. A results directory with a `noop` event was not a real fault;
   plots may draw it but the paper never reports it. (`cloud_vm` is added only if Profile C is
   used, by a later ADR.)
2. `kind` is unchanged. Every event's `params` carries **`action`**, the interface method that
   emitted it, so the pairs stay distinguishable without new kinds:

   | method | kind | params |
   |---|---|---|
   | `kill` | `kill` | `{action: "kill", signal: "SIGKILL"}` |
   | `stop` | `kill` | `{action: "stop", signal: "SIGTERM"}` |
   | `restart` | `restart` | `{action: "restart"}` |
   | `pause` | `pause` | `{action: "pause", seconds}` |
   | `partition` / `heal` | `partition` | `{action: "partition" \| "heal"}` (target `a<->b`) |
   | `delay` / `clear_delay` | `delay` | `{action: "delay", ms, jitter_ms}` / `{action: "clear_delay"}` |

3. `t_us` is the driver-monotonic time at which the fault **took effect** (the command
   returned), not when it was issued.

Older runs have no `events.jsonl`, so nothing existing becomes invalid.
