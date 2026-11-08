#!/usr/bin/env bash
# Hardware ceiling for a profile (M6, PROJECT_PLAN §8): records the host (cores, RAM, disk type),
# then loads the dataset slice into 1, 2 and 4 shards on a fresh cluster each and records every
# container's memory once all replicas have applied the load.
#
#     scripts/capacity.sh --profile single                  # 1, 2, 4 shards x 1M vectors
#     scripts/capacity.sh --profile single --shards 4 --size 100000
#
# Writes one results/capacity-<profile>-<ts>-<sha>/ per shard count: manifest.json (figure
# "capacity", hosts = this machine) and driver.log, which holds the per-container table (free
# form: the results schema has no capacity file, and none is needed since no plot reads it).
# Memory is docker stats' usage (cgroup memory minus page cache), next to each container's limit.
# Only Profile S is scripted: on L and C run it once per node with that node's shards.
set -euo pipefail
cd "$(dirname "$0")/.."

PROFILE="" SHARDS=1,2,4 SIZE=1000000
while [ $# -gt 0 ]; do
  case $1 in
    --profile) PROFILE=$2; shift 2;;
    --shards) SHARDS=$2; shift 2;;
    --size) SIZE=$2; shift 2;;
    *) echo "usage: $0 --profile single [--shards 1,2,4] [--size N]" >&2; exit 2;;
  esac
done
[ "$PROFILE" = single ] || { echo "capacity.sh: only --profile single is scripted (run per node on L/C)" >&2; exit 2; }
docker info >/dev/null 2>&1 || { echo "capacity.sh: the Docker daemon is not reachable" >&2; exit 1; }
[ -f data/sift1m/base-clustered.fbin ] || { echo "capacity.sh: data/sift1m missing (eval/runbooks/README.md)" >&2; exit 1; }

PY=.venv/bin/python; [ -x $PY ] || PY=python3
DC="docker compose -f deploy/compose.yaml"
SCRATCH=$(mktemp -d); trap 'rm -rf "$SCRATCH"' EXIT

# Runs in the driver container: insert rows [0, size) and wait until every replica applied them.
cat > "$SCRATCH/load.py" <<'PY'
import sys, time
sys.path.insert(0, "eval")
from driverlib import manifest as mf
from driverlib.client import Offsets, Producer, Router, next_offsets
n = int(sys.argv[1])
cfg = mf.resolved_config()
Router(cfg["VS_ROUTER_ADDR"], 10.0).wait_ready(600)
offsets = Offsets.from_template(cfg["VS_SHARD_ADDR_TEMPLATE"], int(cfg["VS_SHARD_COUNT"]),
                                int(cfg["VS_REPLICATION_FACTOR"]), 10.0)
prod = Producer(["producer", "--data", "/dataset/base-clustered.fbin"])
pending, t0 = {}, time.monotonic()
for s in range(0, n, 10_000):
    next_offsets(prod.send({"op": "insert", "ns": "default", "start": s, "end": min(n, s + 10_000)}), pending)
offsets.wait_applied(pending, 3600)
prod.close()
print(f"load_s={time.monotonic() - t0:.1f}")
PY

# Runs on the host: manifest.json (validated by the driver's writer) and driver.log.
cat > "$SCRATCH/record.py" <<'PY'
import os, sys
sys.path.insert(0, "eval")
from driverlib import manifest as mf
from driverlib.writers import RunWriter
profile, n, size, started, load_line, stats_path = sys.argv[1:7]
env = dict(l.strip().split("=", 1) for l in open("deploy/profiles/%s/profile.env" % profile)
           if "=" in l and not l.lstrip().startswith("#"))
env["VS_SHARD_COUNT"] = n
cfg = mf.resolved_config({k: v for k, v in env.items() if k.startswith("VS_")})
sha, dirty = mf.git_state()
rid = mf.run_id("capacity", profile, sha, "results")
w = RunWriter(os.path.join("results", rid))
rows = [l.rstrip("\n").split("\t") for l in open(stats_path) if l.strip()]
with open(os.path.join(w.dir, "driver.log"), "w") as f:
    f.write(f"{n} shards x RF {cfg['VS_REPLICATION_FACTOR']}, {size} vectors, {load_line}\n")
    f.write("container\tmem_usage / limit\tmem_pct\n")
    for r in sorted(rows):
        f.write("\t".join(r) + "\n")
m = {
    "run_id": rid, "figure": "capacity", "profile": profile, "system": "system",
    "started_utc": started, "finished_utc": mf.utc_now(), "git_sha": sha, "git_dirty": dirty,
    "dataset": {"name": "sift", "slice_size": int(size), "dim": 128, "metric": cfg["VS_INDEX_METRIC"]},
    "runbook": mf.runbook_info(os.path.join(mf.ROOT, "data", "sift1m", "runbook.jsonl")),
    "config": cfg,
    "topology": {"shards": int(n), "replication_factor": int(cfg["VS_REPLICATION_FACTOR"]),
                 "partitions": int(cfg["VS_PARTITIONS"]), "placement_mode": cfg["VS_PLACEMENT_MODE"]},
    "hosts": [mf.this_host("all" if profile == "single" else "shard")],
    "network": None,
    "notes": f"capacity: {size} vectors into {n} shards; per-container memory in driver.log; {load_line}",
}
w.manifest(m)
print(rid)
print(open(os.path.join(w.dir, "driver.log")).read())
PY

for n in ${SHARDS//,/ }; do
  echo "=== capacity: $n shards, $SIZE vectors $(date -u +%FT%TZ)"
  $DC down -v --remove-orphans >/dev/null 2>&1 || true
  make -s render PROFILE="$PROFILE" SET="VS_SHARD_COUNT=$n"
  $DC up -d
  # Services retry on their own, but the producer gives up at once if the broker is not up yet.
  timeout 120 $DC exec -T redpanda rpk cluster health --watch --exit-when-healthy >/dev/null
  started=$(date -u +%FT%TZ)
  load_line=$($DC run --rm -T -v "$SCRATCH/load.py:/app/load.py:ro" --entrypoint python driver load.py "$SIZE" | tail -1)
  sleep 10   # let post-load allocations settle before sampling
  docker stats --no-stream --format '{{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}' $($DC ps -q) > "$SCRATCH/stats.tsv"
  $PY "$SCRATCH/record.py" "$PROFILE" "$n" "$SIZE" "$started" "$load_line" "$SCRATCH/stats.tsv"
done

$DC down -v --remove-orphans >/dev/null 2>&1 || true
make -s render PROFILE="$PROFILE"
free -b | awk '/^Mem:/ {printf "host: %.1f GiB RAM, %.1f GiB available now\n", $2/2^30, $7/2^30}'
