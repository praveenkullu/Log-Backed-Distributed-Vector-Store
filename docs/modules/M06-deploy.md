# M6 — Deployment & profiles

**Tier 1 · depends on M0 (names and env keys only) · Track A · Week 1, revisited week 7**

## Purpose

Make the same code run on one laptop, on two laptops over a LAN, and on cloud VMs, with no code
change — one config directory and one command. This module is what lets the team keep working when
the hardware situation changes, which over nine weeks it will.

**Rule: no Go or Python source knows which profile it is on.** Everything that differs lives in
`deploy/profiles/<name>/`. You own that boundary; you do not own any application source.

## Owned paths

```
deploy/
├── compose.yaml              # THE single topology file (Compose Spec + deploy: keys)
└── profiles/
    ├── single/profile.env
    ├── lan/   profile.env  nodes.yaml  swarm-join.sh
    └── cloud/ profile.env  nodes.yaml
infra/cloud/ up.sh  down.sh
scripts/capacity.sh  scripts/preflight.sh
Dockerfiles for shard/router/producer/driver/sidecar (co-located with compose.yaml)
```

## Why one compose file works for all three profiles

A Compose Spec file runs directly under `docker compose` on one host, and the *same file* deploys to
a multi-host Swarm with `docker stack deploy`. Nothing is rewritten on a profile switch — but only
if you restrict yourself to keys both tools honour:

- **Use `deploy.resources.limits`** for CPU and memory. **Never `cpuset`** (Swarm ignores it).
- **No `container_name`** (Swarm rejects it).
- **Never rely on `depends_on` ordering.** Services retry their own connections. Swarm does not
  honour `depends_on` at all, so a service that assumes it will work on Profile S and fail on L.
- **Address services by service name only** — Docker DNS resolves them in both modes. No
  `localhost`, no IPs. `sidecar-{i}-r{j}` is a separate service placed on the same node as `shard-{i}-r{j}` with the
  same placement constraint (ADR-002); the shard finds it by name.
- **Node placement via `deploy.placement.constraints` on node labels** (`node.labels.role`), so
  Profile S ignores them and L/C honour them.

Services, with names frozen by M0: `redpanda`, `router`, `shard-{i}-r{j}`, `sidecar-{i}-r{j}`,
`driver`. Topic `vectors` with `VS_PARTITIONS` partitions, created by an init step or the producer.

Redpanda on a single host runs with `--smp 1 --memory 1G --overprovisioned`, or it will fight the
shards for cores and quietly distort every latency figure.

## `profile.env` — the only thing that differs

Each profile sets: `VS_PROFILE`, `VS_SHARD_COUNT`, `VS_REPLICATION_FACTOR`, per-container CPU and
memory limits, dataset slice size, and the fault backend name. Nothing else.

`make up PROFILE=<name>` loads `deploy/profiles/<name>/profile.env` and then either
`docker compose up` (single) or `docker stack deploy` (lan, cloud).

## Profile S — single machine (default for all development)

**Week-1 P-task: `scripts/capacity.sh`.** Record cores, RAM and disk type; then load the 1M slice
into 1, 2 and 4 shards and record each container's RSS. Output goes into the manifest's `hosts`
field and tells the team the largest configuration that fits. **This runs on day 1, on every machine
anyone has** — the hardware ceiling is a HIGH risk and guessing it is how week 8 gets lost.

**Capacity ladder** — shrink strictly in this order:
1. dataset slice 10M → 5M → 2M → 1M
2. shard count 8 → 4 → 2
3. RF 2 → 1, **only** for the F5 campaign, never for F3 or F4 (they measure fault tolerance; RF=1
   would make them measure nothing).

**Shared-machine schedule.** Two people, one machine: Track A owns it on odd days, Track B owns it
for long evaluation runs overnight and at weekends. Put the calendar in
`docs/machine-schedule.md` and keep it current — this is a real constraint, not a formality.

## Profile L — personal machines on one LAN

2–4 machines in one Docker Swarm, managed from any of them. Best disk runs `redpanda` and `router`;
the rest run shards, placed by node labels in `nodes.yaml`.

**Week-1 P-tasks:** `swarm-join.sh`, `nodes.yaml` labels, and a latency baseline between machines
(`ping` + `iperf3`) recorded into the manifest's `network` field. Run `capacity.sh` on every node.

Things that will bite you:
- **Heterogeneous machines.** Set *identical* CPU and memory limits per shard container, at or below
  the weakest node's capacity. Otherwise F5 measures the hardware mix rather than fan-out cost.
- **Wi-Fi jitter.** Use wired Ethernet for campaigns, or report the jitter band from the baseline.
- **Personal machines vanish.** No campaign starts unless every node passes `make preflight`.

**`scripts/preflight.sh` must check:** identical image SHA on every node, clocks within 50 ms
(chrony), free RAM ≥ the configured limit, disk space for the slice, and Swarm node readiness.

Bonus: pulling an Ethernet cable is a legitimate F4 data point and costs nothing to try.

## Profile C — limited cloud budget

**The cloud is only for time-boxed campaigns, never for development.** Code is finished on S or L
first, and a campaign is the exact `reproduce.sh` command already dry-run at 1M locally.

Topology: 1 broker+router VM + 4 shard VMs, identical instance type, one region and zone, same stack
file and labels as Profile L. Spot/preemptible for shards, on-demand for the broker, cheapest
general-purpose type with ≥ 16 GB RAM.

**Cost caps, both mandatory:**
- Every VM runs `shutdown -h +<campaign_hours*60>` **at boot**. This is the hard cap, and it must be
  in the boot script rather than something a human remembers.
- Billing alerts at 50% and 90% of budget.
- `cost ≈ VMs × hourly_rate × campaign_hours × 1.2` (the 1.2 covers storage, egress and reruns).
  If it exceeds budget, cut configurations (fewer F5 points) before cutting runs per point — three
  runs per point is a reporting requirement.

**`rsync results/ back after every run and before `down.sh`.** Never leave data only on a spot VM.

## Done criteria

- [ ] `make up PROFILE=single` brings up the full stack on one host; `make down` cleans up.
- [ ] The same `compose.yaml` deploys to a 2-node Swarm with `docker stack deploy` — verified, not
      assumed.
- [ ] `scripts/capacity.sh` run on every available machine, results committed, and the available
      profiles decided.
- [ ] `scripts/preflight.sh` passes on Profile L and fails loudly on a deliberately mismatched node.
- [ ] No `localhost`, no hardcoded IP, no `container_name`, no `cpuset` anywhere in `deploy/`
      (grep for them in CI).
- [ ] `infra/cloud/up.sh` creates a cluster with auto-shutdown armed at boot; `down.sh` destroys it.
- [ ] A profile switch S → L is ≤ ½ day of work, as PROJECT_PLAN §9 claims.

## Out of scope

Application code of any kind. Fault *injection* (M10 — you provide the service names and the Swarm
access it drives). The experiments (M9). `reproduce.sh` and `make demo` (M12).
