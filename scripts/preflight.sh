#!/usr/bin/env bash
# Node checks before a campaign (M6). Exits non-zero, naming every failed check, so that no
# campaign starts on a node that cannot finish it.
#
#     scripts/preflight.sh                   # PROFILE from the environment, default single
#     PROFILE=lan scripts/preflight.sh       # also: every Swarm node ready, same images, clocks
#
# Checks on this node (all profiles):
#   docker daemon reachable; every vectorstore/*:dev image present, with no code change since
#   the commit they were built from;
#   clock synchronised (NTP); available RAM >= the stack's memory limits on this node;
#   the dataset present; free disk >= MIN_FREE_GB (default 8: a run's volumes take about 5 GB).
# Extra checks on lan/cloud (Swarm): every node Ready and Active, and over SSH (node hostname)
#   the same image ids as this node and a clock offset under MAX_SKEW_MS (default 50).
set -uo pipefail
cd "$(dirname "$0")/.."

PROFILE=${PROFILE:-single}
ENV_FILE=deploy/profiles/$PROFILE/profile.env
MIN_FREE_GB=${MIN_FREE_GB:-8}
MAX_SKEW_MS=${MAX_SKEW_MS:-50}
IMAGES="vectorstore/go:dev vectorstore/sidecar:dev vectorstore/driver:dev"

FAILS=0
ok()   { printf '  ok    %s\n' "$*"; }
fail() { printf '  FAIL  %s\n' "$*"; FAILS=$((FAILS + 1)); }

[ -f "$ENV_FILE" ] || { echo "preflight: $ENV_FILE missing: unknown profile '$PROFILE'" >&2; exit 2; }
envval() { sed -n "s/^$1=//p" "$ENV_FILE" | tail -1; }
# "256m" / "1.5g" / "1536m" -> bytes
bytes() { awk -v s="$1" 'BEGIN { n = s + 0; u = tolower(substr(s, length(s)));
  if (u == "k") n *= 1024; else if (u == "m") n *= 1024^2; else if (u == "g") n *= 1024^3; printf "%d", n }'; }

echo "preflight: profile $PROFILE on $(hostname)"

# Docker and images
if ! docker info >/dev/null 2>&1; then
  fail "docker daemon not reachable"
  echo "preflight: $FAILS check(s) failed"; exit 1
fi
ok "docker $(docker version --format '{{.Server.Version}}')"

for img in $IMAGES; do
  docker image inspect "$img" >/dev/null 2>&1 || fail "image $img missing (make images)"
done
# make images stamps the driver with the commit it was built from; images older than the last
# change to code or deploy files would run stale code.
built=$(docker image inspect vectorstore/driver:dev --format '{{range .Config.Env}}{{println .}}{{end}}' 2>/dev/null \
  | sed -n 's/^GIT_SHA=//p')
if [ -n "$built" ] && git cat-file -e "$built^{commit}" 2>/dev/null; then
  if git diff --quiet "$built" HEAD -- cmd internal proto sidecar eval deploy go.mod go.sum ':!*.md'; then
    ok "images built from ${built:0:7}; no code change since"
  else
    fail "images built from ${built:0:7}, code changed since (make images)"
  fi
elif docker image inspect vectorstore/driver:dev >/dev/null 2>&1; then
  fail "driver image has no known GIT_SHA (${built:-none}); rebuild with make images"
fi

# Clock
if command -v chronyc >/dev/null && off=$(chronyc tracking 2>/dev/null | awk '/^System time/ {print $4 * 1000}'); [ -n "${off:-}" ]; then
  awk -v o="$off" -v m="$MAX_SKEW_MS" 'BEGIN { exit !(o < m) }' && ok "chrony offset ${off} ms" || fail "chrony offset ${off} ms >= $MAX_SKEW_MS ms"
elif [ "$(timedatectl show -p NTPSynchronized --value 2>/dev/null)" = yes ]; then
  ok "clock NTP-synchronised (timedatectl)"
else
  fail "clock not NTP-synchronised (start chronyd or systemd-timesyncd)"
fi

# RAM: on single every container runs here; on lan/cloud check the largest per-node unit
# (one shard plus its sidecar, ADR-002), the broker and the router.
n=$(envval VS_SHARD_COUNT); rf=$(envval VS_REPLICATION_FACTOR)
pair=$(( $(bytes "$(envval SHARD_MEM)") + $(bytes "$(envval SIDECAR_MEM)") ))
infra=$(( $(bytes "$(envval ROUTER_MEM)") + $(bytes "$(envval BROKER_MEM)") ))
if [ "$PROFILE" = single ]; then need=$(( n * rf * pair + infra )); what="$n shards x RF $rf + broker + router"
else need=$(( pair > infra ? pair : infra )); what="largest per-node unit"; fi
avail=$(awk '/^MemAvailable:/ {print $2 * 1024}' /proc/meminfo)
gib() { awk -v b="$1" 'BEGIN { printf "%.1f GiB", b / 2^30 }'; }
# Limits are ceilings, not reservations, and Profile S overcommits them. The hard check is
# against what scripts/capacity.sh measured for this shard count (+25%), when it has been run.
measured=$(python3 - "$PROFILE" "$n" <<'PY' 2>/dev/null
import glob, json, os, re, sys
profile, n = sys.argv[1], int(sys.argv[2])
units = {"b": 1, "kib": 2**10, "mib": 2**20, "gib": 2**30, "kb": 1e3, "mb": 1e6, "gb": 1e9}
for d in sorted(glob.glob(f"results/capacity-{profile}-*"), reverse=True):
    try:
        if json.load(open(os.path.join(d, "manifest.json")))["topology"]["shards"] != n:
            continue
        total = 0.0
        for line in open(os.path.join(d, "driver.log")).readlines()[2:]:
            m = re.match(r"[^\t]+\t([\d.]+)\s*([A-Za-z]+)\s*/", line)
            if m:
                total += float(m.group(1)) * units[m.group(2).lower()]
        print(int(total), os.path.basename(d))
        break
    except (OSError, KeyError, ValueError):
        continue
PY
)
if [ -n "$measured" ]; then
  used=${measured%% *}; want=$(( used * 5 / 4 ))
  [ "$avail" -ge "$want" ] && ok "RAM available $(gib "$avail") >= $(gib "$want") (measured $(gib "$used") + 25%, ${measured#* })" \
    || fail "RAM available $(gib "$avail") < $(gib "$want") (measured $(gib "$used") + 25%, ${measured#* })"
else
  echo "  warn  no capacity run for $n shards (scripts/capacity.sh): checking limits only"
fi
[ "$avail" -ge "$need" ] && ok "RAM available $(gib "$avail") >= limits $(gib "$need") ($what)" \
  || echo "  warn  RAM available $(gib "$avail") < limits $(gib "$need") ($what): limits overcommit this host"
[ -n "$measured" ] || [ "$avail" -ge "$need" ] || [ "$PROFILE" = single ] \
  || fail "RAM below limits and no capacity run to show the stack fits"

# Dataset and disk
data=$(envval DATA_DIR); data=${data:-../data/sift1m}; data=deploy/$data
for f in base-clustered.fbin query.fbin runbook.jsonl centroids.bin; do
  [ -f "$data/$f" ] || fail "dataset file $data/$f missing (eval/runbooks/README.md)"
done
[ -d "$data/gt-q1000" ] || fail "ground truth $data/gt-q1000 missing (eval/gt/compute.py)"
free_gb=$(df -Pk "$(docker info --format '{{.DockerRootDir}}' 2>/dev/null || echo /)" . | awk 'NR > 1 {print int($4 / 1048576)}' | sort -n | head -1)
[ "$free_gb" -ge "$MIN_FREE_GB" ] && ok "free disk ${free_gb} GB >= $MIN_FREE_GB GB" || fail "free disk ${free_gb} GB < $MIN_FREE_GB GB"

# Swarm (lan/cloud)
if [ "$PROFILE" != single ]; then
  if [ "$(docker info --format '{{.Swarm.LocalNodeState}}/{{.Swarm.ControlAvailable}}')" != active/true ]; then
    fail "this node is not a Swarm manager (deploy/profiles/$PROFILE/swarm-join.sh)"
  else
    here_ids=$(for img in $IMAGES; do docker image inspect "$img" --format '{{.Id}}' 2>/dev/null; done)
    me=$(docker info --format '{{.Name}}')
    while read -r host status avail; do
      [ "$status/$avail" = Ready/Active ] || { fail "node $host is $status/$avail"; continue; }
      [ "$host" = "$me" ] && continue
      ids=$(ssh -o BatchMode=yes -o ConnectTimeout=5 "$host" \
        "for i in $IMAGES; do docker image inspect \$i --format '{{.Id}}' 2>/dev/null; done") \
        || { fail "node $host: ssh failed"; continue; }
      [ "$ids" = "$here_ids" ] && ok "node $host: same images" || fail "node $host: image ids differ from $me"
      t0=$(date +%s%3N); remote=$(ssh -o BatchMode=yes "$host" 'date +%s%3N'); t1=$(date +%s%3N)
      skew=$(( remote - (t0 + t1) / 2 )); skew=${skew#-}
      [ "$skew" -lt "$MAX_SKEW_MS" ] && ok "node $host: clock skew ${skew} ms" \
        || fail "node $host: clock skew ${skew} ms >= $MAX_SKEW_MS ms"
    done < <(docker node ls --format '{{.Hostname}} {{.Status}} {{.Availability}}')
  fi
fi

if [ "$FAILS" -gt 0 ]; then echo "preflight: $FAILS check(s) failed"; exit 1; fi
echo "preflight: all checks passed"
