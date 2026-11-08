#!/usr/bin/env bash
# Regenerate every figure available on a profile from a clean clone (M12):
#
#     scripts/reproduce.sh --profile single            # everything: about 40 h on a 4-core laptop
#     scripts/reproduce.sh --profile single --only f3  # one figure (f1 f2 f3 f4 f5), then plots
#
# Steps: images (M6) -> dataset, runbook, ground truth (M7) -> baselines (M8) -> driver runs on a
# fresh cluster each (M9, faults via M10) -> make figures (M11) into paper/figures/.
# Results land in results/ (one directory per run). Runs are strictly one at a time: campaigns
# compete for CPU with anything else on the host, so do not build or test while this runs.
# Only Profile S is scripted end to end; L and C also need make preflight on every node.
set -euo pipefail
cd "$(dirname "$0")/.."

PROFILE="" ONLY=""
while [ $# -gt 0 ]; do
  case $1 in
    --profile) PROFILE=$2; shift 2;;
    --only) ONLY=$2; shift 2;;
    *) echo "usage: $0 --profile single [--only f1|f2|f3|f4|f5]" >&2; exit 2;;
  esac
done
[ "$PROFILE" = single ] || { echo "reproduce.sh: only --profile single is scripted end to end" >&2; exit 2; }
want() { [ -z "$ONLY" ] || [ "$ONLY" = "$1" ]; }

PY=.venv/bin/python
DATA=data/sift1m
DC="docker compose -f deploy/compose.yaml"
FAULTS="-f deploy/profiles/single/faults.yaml"

log() { echo "=== $* $(date -u +%FT%TZ)"; }

# Brings up an empty cluster; extra args are profile.env overrides (KEY=VALUE).
fresh() {
  $DC down -v --remove-orphans >/dev/null 2>&1 || true
  make -s render PROFILE=single SET="$*"
  $DC up -d
  # Services retry on their own, but the producer gives up at once if the broker is not up yet.
  timeout 120 $DC exec -T redpanda rpk cluster health --watch --exit-when-healthy >/dev/null
}
drive() { $DC "$@"; }

log "setup"
make sidecar-deps >/dev/null
$PY -m pip install -q -r eval/requirements.txt
make images
if [ ! -f $DATA/runbook.jsonl ]; then
  $PY eval/datasets/fetch.py --out $DATA
  $PY eval/runbooks/make_runbook.py --base $DATA/base.fbin --out $DATA
fi
[ -d $DATA/gt-q1000 ] || $PY eval/gt/compute.py --data $DATA --queries 1000 --out $DATA/gt-q1000
make -s render PROFILE=single   # compose.yaml must exist for the first down

if want f1; then
  log "F1 baselines"
  $PY eval/baselines/single_node.py --profile single --data $DATA --gt $DATA/gt-q1000 --runs 3
  $PY eval/baselines/rebuild.py --profile single --data $DATA --gt $DATA/gt-q1000 --intervals 64,128,256 --runs 3
  for ef in 128 256 512 1024; do   # control sweep (f1-efsweep)
    $PY eval/baselines/single_node.py --profile single --data $DATA --gt $DATA/gt-q1000 --runs 3 --ef-search $ef
  done
  for r in 1 2 3; do
    log "F1 system run $r/3"; fresh
    drive run --rm -T driver --profile single --figure f1 --data /dataset --gt /dataset/gt-q1000 --runs 1 \
      --notes "F1 system run $r/3, 4 shards x RF2, hash"
  done
fi

if want f2; then
  # 8000/s is past what the cluster sustains once the graph passes ~370k (lag grows without
  # bound and the inserter runs out of SIFT ids), so the 300k series stops at 4000/s.
  for size in 100000 300000; do for r in 1 2 3; do
    rates=0,1000,4000,8000; [ $size = 300000 ] && rates=0,1000,4000
    log "F2 preload $size run $r/3"; fresh
    drive run --rm -T driver --profile single --figure f2 --data /dataset --preload $size \
      --insert-rates $rates --probes 50 --notes "F2 run $r/3, 4 shards x RF2, hash, graph size $size + background"
  done; done
fi

if want f3; then
  for size in 25000 100000 400000 990000; do for mode in full ckpt; do for r in 1 2 3; do
    ivl=300; [ $mode = full ] && ivl=0
    log "F3 $mode $size run $r/3"; fresh VS_CHECKPOINT_INTERVAL_SEC=$ivl
    drive $FAULTS run --rm -T driver --profile single --figure f3 --data /dataset --preload $size --tail 10000 \
      --fault stop --fault-backend docker_local --notes "F3 run $r/3, 4 shards x RF2, hash, recovery=$mode, index $size + 10k tail"
  done; done; done
fi

if want f4; then
  for mode in hash centroid; do for r in 1 2 3; do
    log "F4 $mode run $r/3"; fresh VS_PLACEMENT_MODE=$mode
    drive $FAULTS run --rm -T driver --profile single --figure f4 --data /dataset --preload 1000000 \
      --reachable 4,3,2,1 --fault-backend docker_local --notes "F4 run $r/3, 4 shards x RF2, $mode, kill both replicas per lost shard"
  done; done
fi

if want f5; then
  for n in 1 2 4 8; do for mode in hash centroid; do for r in 1 2 3; do
    log "F5 $mode N=$n run $r/3"; fresh VS_SHARD_COUNT=$n VS_PLACEMENT_MODE=$mode
    drive run --rm -T driver --profile single --figure f5 --data /dataset --gt /dataset/gt-q1000 --runs 1 \
      --search-every 4 --notes "F5 run $r/3, $n shards x RF2, $mode, fixed host cores (one laptop), search every 4th step"
  done; done; done
fi

$DC down -v --remove-orphans >/dev/null 2>&1 || true
make -s render PROFILE=single
log "figures"
make figures
