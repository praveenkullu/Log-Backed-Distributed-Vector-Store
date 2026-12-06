#!/usr/bin/env bash
# make demo (M12): ingest -> kill a shard -> show coverage metadata -> recover -> recall restored.
# Profile S, about two minutes. Needs `make images` once, the dataset in data/sift1m/
# (eval/runbooks/README.md) and the .venv (make sidecar-deps). It REPLACES any running stack.
set -euo pipefail
cd "$(dirname "$0")/.."
N=${DEMO_VECTORS:-50000}
DC="docker compose -f deploy/compose.yaml"
say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

say "fresh 4-shard x RF2 cluster (Redpanda log + 8 shard replicas + router)"
make -s render PROFILE=single
$DC down -v --remove-orphans >/dev/null 2>&1 || true
$DC up -d >/dev/null 2>&1
for _ in $(seq 60); do   # the producer does not retry topic creation: wait for the broker first
  $DC exec -T redpanda rpk cluster health 2>/dev/null | grep -q 'Healthy:.*true' && break
  sleep 1
done

say "ingest $N SIFT vectors into the log; replicas consume and index them"
$DC run --rm -T --entrypoint producer driver --data /dataset/base-clustered.fbin --load "$N" >/dev/null
for _ in $(seq 120); do   # replicas apply the log asynchronously; wait until search sees it all
  out=$($DC run --rm -T -v "$PWD/scripts:/w" --entrypoint python driver /w/f4search.py "$N" 200 2>/dev/null | tail -1) || true
  python3 -c "import json,sys; r=json.loads(sys.argv[1]); sys.exit(not (r['coverage_min']==1.0 and r['recall_full_gt']>=0.95))" "$out" 2>/dev/null && break
  sleep 2
done
echo "$out"

say "kill one replica, then both replicas of shard-0, then restart them (log replay)"
.venv/bin/python scripts/fault-check.py "$N" 200 "${DEMO_EVENTS:-/dev/null}"
say "every line above: coverage the router reported, and recall@10 vs. exact ground truth"
