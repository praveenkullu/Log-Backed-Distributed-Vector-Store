#!/usr/bin/env python3
"""M10's last done criterion on the real Profile S stack (run from the repo root, stack up and
holding the first N vectors of base-clustered.fbin in namespace "default"):

    .venv/bin/python scripts/fault-check.py 100000 1000 events.jsonl

Kill one replica -> coverage 1.0; kill both of shard-0 -> coverage 0.75 and recall matching exact
GT over the covered partitions; restart -> coverage back to 1.0. Faults go through eval/faults'
docker_local backend on the host; searches run in a driver container (scripts/f4search.py). The
campaign path is `driver.py --figure f4` in a driver container given the Docker socket by
deploy/profiles/single/faults.yaml; this script stays as a quick host-side check."""
import json, os, subprocess, sys, time
sys.path.insert(0, ".")
from eval.faults import make

N, Q, OUT = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
COMPOSE = ["docker", "compose", "-f", "deploy/compose.yaml"]
events = open(OUT, "w")

def run(*a, inp=None):
    return subprocess.run([*COMPOSE, "run", "--rm", "-T", *a], input=inp, capture_output=True, text=True, check=True).stdout

def status():
    return [l.split() for l in run("--entrypoint", "admin", "driver", "status").splitlines() if l.startswith("shard-")]

def search(label):
    out = run("-v", f"{os.path.abspath('scripts')}:/w", "--entrypoint", "python", "driver", "/w/f4search.py", str(N), str(Q))
    rec = {"label": label, **json.loads(out.strip().splitlines()[-1])}
    print(json.dumps(rec), flush=True)
    return rec

def wait_reachable(want: dict):
    for _ in range(120):
        st = {r[0]: r[1] == "true" for r in status()}
        if all(st[k] == v for k, v in want.items()):
            return
        time.sleep(1)
    raise TimeoutError(f"cluster never reached {want}")

with make("docker_local", sink=lambda e: events.write(json.dumps(e) + "\n")) as f:
    r0 = search("all up")
    f.kill("shard-0-r1"); wait_reachable({"shard-0-r1": False})
    r1 = search("shard-0-r1 killed")
    f.kill("shard-0-r0"); wait_reachable({"shard-0-r0": False, "shard-0-r1": False})
    r2 = search("shard-0 both replicas killed")
    f.restart("shard-0-r0"); f.restart("shard-0-r1")
    wait_reachable({"shard-0-r0": True, "shard-0-r1": True})
for _ in range(120):  # restarted replicas replay the log before they answer at full coverage
    r3 = search("shard-0 restarted")
    if r3["coverage_min"] == 1.0 and r3["recall_full_gt"] >= r0["recall_full_gt"] - 0.01:
        break
    time.sleep(5)
ok = (r0["coverage_min"] == 1.0 and r1["coverage_min"] == 1.0 and abs(r1["recall_full_gt"] - r0["recall_full_gt"]) < 0.01
      and r2["coverage_max"] == 0.75 and r2["missing_partitions"] == 16
      and abs(r2["recall_covered_gt"] - r0["recall_full_gt"]) < 0.02 and r3["coverage_min"] == 1.0)
print("CRITERION", "PASS" if ok else "FAIL")
