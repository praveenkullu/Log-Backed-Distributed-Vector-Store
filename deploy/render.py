#!/usr/bin/env python3
"""Render deploy/compose.yaml for a profile (M6).

    python3 deploy/render.py single > deploy/compose.yaml      (make up does this)
    python3 deploy/render.py single --set VS_SHARD_COUNT=8 --set VS_PLACEMENT_MODE=centroid
                                                               (make up SET="VS_SHARD_COUNT=8 ...")

The topology is one Compose Spec file that runs under `docker compose` (Profile S) and
`docker stack deploy` (Profiles L and C). Compose cannot loop, and F5 needs 1, 2, 4 and 8
shards, so the file is rendered from VS_SHARD_COUNT and VS_REPLICATION_FACTOR in
deploy/profiles/<name>/profile.env. Nothing else varies between profiles.

Rules kept by construction: no container_name, no cpuset, no depends_on (services retry),
no localhost or IPs (service names only), limits via deploy.resources.
"""

from __future__ import annotations

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REDPANDA = "docker.redpanda.com/redpandadata/redpanda:v24.2.7"
GO_IMAGE = "vectorstore/go:dev"
SIDECAR_IMAGE = "vectorstore/sidecar:dev"
DRIVER_IMAGE = "vectorstore/driver:dev"

# Contract keys every Go service receives when the profile sets them.
PASSED = ["VS_PROFILE", "VS_SHARD_COUNT", "VS_REPLICATION_FACTOR", "VS_PARTITIONS", "VS_PLACEMENT_MODE",
          "VS_INSERT_BATCH_SIZE", "VS_CHECKPOINT_INTERVAL_SEC", "VS_INDEX_DIM", "VS_INDEX_METRIC",
          "VS_INDEX_M", "VS_INDEX_EF_CONSTRUCTION", "VS_INDEX_EF_SEARCH", "VS_INDEX_MAX_ELEMENTS",
          "VS_ROUTER_FANOUT_TIMEOUT_MS", "VS_ROUTER_MIN_COVERAGE", "VS_ROUTER_PROBE", "VS_REPLICA_SELECT",
          "VS_LOG_LEVEL"]


def load_env(path: str) -> dict[str, str]:
    env = {}
    for line in open(path):
        line = line.strip()
        if line and not line.startswith("#"):
            k, _, v = line.partition("=")
            env[k.strip()] = v.strip()
    return env


def environment(env: dict[str, str], extra: dict[str, str]) -> list[str]:
    out = [f"{k}={env[k]}" for k in PASSED if k in env]
    out += [f"{k}={v}" for k, v in extra.items()]
    out.append("VS_CENTROIDS_PATH=/dataset/centroids.bin")
    return out


def limits(cpus: str, mem: str) -> list[str]:
    return ["    deploy:", "      resources:", "        limits:", f"          cpus: '{cpus}'",
            f"          memory: {mem}", "      restart_policy:", "        condition: on-failure"]


def service(name: str, image: str, command: list[str] | None, env: list[str], volumes: list[str],
            lim: list[str]) -> list[str]:
    out = [f"  {name}:", f"    image: {image}", "    restart: on-failure", "    networks: [vs]"]
    if command:
        out.append("    command: [" + ", ".join(f'"{c}"' for c in command) + "]")
    if env:
        out.append("    environment:")
        out += [f"      - {e}" for e in env]
    if volumes:
        out.append("    volumes:")
        out += [f"      - {v}" for v in volumes]
    return out + lim


def render(profile: str, overrides: dict[str, str] | None = None) -> str:
    env = load_env(os.path.join(HERE, "profiles", profile, "profile.env"))
    for k, v in (overrides or {}).items():
        # Campaign sweeps (F5: shard count, placement mode) vary only keys the profile already sets.
        if k not in env:
            raise SystemExit(f"render.py: --set {k}: not a key of profile {profile!r}")
        env[k] = v
    n, rf = int(env["VS_SHARD_COUNT"]), int(env["VS_REPLICATION_FACTOR"])
    data = env.get("DATA_DIR", "../data/sift1m")
    lines = [f"# Rendered by deploy/render.py for profile {profile!r} ({n} shards x RF {rf}). Do not edit.",
             f"name: vectorstore", "services:"]
    lines += service("redpanda", REDPANDA,
                     ["redpanda", "start", "--smp", "1", "--memory", "1G", "--overprovisioned", "--check=false",
                      "--node-id", "0", "--kafka-addr", "PLAINTEXT://0.0.0.0:9092",
                      "--advertise-kafka-addr", "PLAINTEXT://redpanda:9092"],
                     [], ["redpanda-data:/var/lib/redpanda/data"], limits("1.0", env.get("BROKER_MEM", "1536m")))
    lines += service("router", GO_IMAGE, ["router"], environment(env, {}), [f"{data}:/dataset:ro"],
                     limits(env["ROUTER_CPUS"], env["ROUTER_MEM"]))
    vols = ["redpanda-data:"]
    for i in range(n):
        for j in range(rf):
            ckpt = f"ckpt-{i}-r{j}"
            vols.append(f"{ckpt}:")
            # The sidecar writes snapshot files into the checkpoint directory the shard names, so
            # both mount the same volume at the same path (ADR-001, ADR-002).
            lines += service(f"sidecar-{i}-r{j}", SIDECAR_IMAGE, None, [], [f"{ckpt}:/data/checkpoints"],
                             limits(env["SIDECAR_CPUS"], env["SIDECAR_MEM"]))
            lines += service(f"shard-{i}-r{j}", GO_IMAGE, ["shard"],
                             environment(env, {"VS_SHARD_ID": f"shard-{i}", "VS_REPLICA_ID": str(j)}),
                             [f"{ckpt}:/data/checkpoints", f"{data}:/dataset:ro"],
                             limits(env["SHARD_CPUS"], env["SHARD_MEM"]))
    # The driver only runs on demand: docker compose run --rm driver ...
    lines += service("driver", DRIVER_IMAGE, None, environment(env, {}),
                     [f"{data}:/dataset:ro", "../results:/app/results"], [])
    lines.insert(lines.index("  driver:") + 1, "    profiles: [tools]")
    lines += ["networks:", "  vs:", "    driver: ${NETWORK_DRIVER:-bridge}", "volumes:"]
    lines += [f"  {v}" for v in vols]
    return "\n".join(lines) + "\n"


def main(argv: list[str]) -> str:
    import argparse
    ap = argparse.ArgumentParser(description="render deploy/compose.yaml for a profile")
    ap.add_argument("profile")
    ap.add_argument("--set", action="append", default=[], metavar="KEY=VALUE",
                    help="override a profile.env key for this render (repeatable)")
    args = ap.parse_args(argv)
    overrides = {}
    for kv in args.set:
        k, sep, v = kv.partition("=")
        if not sep or not k:
            ap.error(f"--set {kv!r}: expected KEY=VALUE")
        overrides[k] = v
    return render(args.profile, overrides)


if __name__ == "__main__":
    sys.stdout.write(main(sys.argv[1:]))
