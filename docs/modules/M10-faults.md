# M10 — Fault injection

**Tier 1 · depends on M6 (service names only) · Track B · Week 5**

## Purpose

Break the system on purpose, identically across all three profiles. Fault tolerance is a hard
requirement of the course brief, not a nice-to-have, and F3 and F4 are both built on this module.
One interface, three backends — so an experiment script never knows whether it is killing a
container on a laptop or stopping a VM in the cloud.

## Owned paths

```
eval/faults/
├── base.py            # the interface every backend implements
├── noop.py            # records intent, touches nothing — for testing the harness
├── docker_local.py    # Profile S: docker kill/start/pause
├── docker_swarm.py    # Profiles L and C: over SSH
├── netem.py           # tc netem delay / loss; iptables partitions
└── cloud_vm.py        # Profile C only: real VM stop/start via the provider CLI
```

## The interface (freeze this first, implement second)

```python
class FaultBackend(ABC):
    def kill(self, service: str) -> Event: ...        # ungraceful; SIGKILL / container kill
    def stop(self, service: str) -> Event: ...        # graceful
    def restart(self, service: str) -> Event: ...
    def pause(self, service: str, seconds: float) -> Event: ...
    def partition(self, a: str, b: str) -> Event: ... # bidirectional network split
    def heal(self, a: str, b: str) -> Event: ...
    def delay(self, service: str, ms: int, jitter_ms: int = 0) -> Event: ...
    def clear_delay(self, service: str) -> Event: ...
    def is_up(self, service: str) -> bool: ...
    def wait_until_up(self, service: str, timeout_s: float) -> bool: ...
```

Every method returns an `Event` that M9 appends to `events.jsonl` (schema in
`docs/results-schema.md`): `{t_us, kind, target, params, backend}`. `kind` is one of
`kill | restart | pause | partition | delay | move_partition | note`. M11 draws these as
annotations on F3, F4 and F6 — an unrecorded fault is an unexplainable kink in a figure.

## Service names (frozen by M0, used verbatim)

`redpanda`, `router`, `shard-{i}-r{j}`, `sidecar-{i}-r{j}`, `driver`. Backends accept these strings
and translate: `docker_local` to container names, `docker_swarm` to `<stack>_<service>` task
lookups, `cloud_vm` to instance names from `nodes.yaml`.

## Backend notes

- **`docker_local`** — `docker kill`, `docker start`, `docker pause/unpause`. `tc netem` inside the
  container needs `NET_ADMIN`; M6's compose file grants it. Simplest and most-used backend; build it
  first.
- **`docker_swarm`** — commands over SSH to the right node. Swarm **restarts killed tasks
  automatically**, which will silently heal your fault and make a recovery experiment look
  impossibly fast. Either scale the service to 0 and back, or set
  `deploy.restart_policy.condition: none` for experiment runs — and document which, because it
  changes what F3 measures.
- **`netem`** — `tc qdisc add dev eth0 root netem delay <ms>ms <jitter>ms` for delay;
  `iptables -A INPUT -s <peer> -j DROP` both ways for partitions. Always implement `heal` and
  `clear_delay`, and **always clear in a `finally`**. A leaked netem rule silently poisons every
  later run on that host, and you will not notice until the numbers stop making sense.
- **`cloud_vm`** — real instance stop/start gives genuine node-level failure for F3 and F4 at scale.
  Slow (minutes), so use it sparingly and record the wait.

## Profile L bonus

On personal machines, **real host failures are legitimate faults**: close a laptop lid, pull an
Ethernet cable. A cable pull is a free, highly defensible F4 data point. Record it as a `note`
event with what you physically did.

## How to test with no other module present

- **`noop.py`** lets M9's experiment scripts be written and tested before any backend works.
- **`docker_local`** is testable against two throwaway containers (`sleep infinity`) — no vector
  store needed. Assert: kill makes `is_up` false; restart makes it true; partition blocks ping
  between them; heal restores it; delay shows up in ping RTT; `clear_delay` removes it.
- Add a test that asserts **no netem rule and no iptables rule survives** a backend teardown.

## Done criteria

- [ ] `base.py` interface frozen and documented before backends are written.
- [ ] `noop`, `docker_local` and `docker_swarm` implemented; `netem` delay and partition working on
      at least Profile S.
- [ ] Every method returns a schema-valid `Event`.
- [ ] Swarm auto-restart interference understood, handled, and documented.
- [ ] Teardown is guaranteed: a test proves no rules leak after an aborted run.
- [ ] Kill one replica of a shard → coverage stays 1.0 (PROJECT_PLAN §13). Kill both → coverage
      matches ground truth. Both driven through this module.
- [ ] `cloud_vm` implemented only if Profile C is actually used.

## Out of scope

The experiments themselves (M9 calls you), plotting (M11), the deployment topology (M6), and all
application code.
