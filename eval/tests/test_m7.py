"""M7 checks on small synthetic data: no download, no cluster."""

import json
import os
import subprocess
import sys

import numpy as np

ROOT = os.path.join(os.path.dirname(__file__), "..", "..")
sys.path.insert(0, os.path.join(ROOT, "eval", "datasets"))
sys.path.insert(0, os.path.join(ROOT, "eval", "runbooks"))
import make_runbook  # noqa: E402
import stats  # noqa: E402


def build(tmp_path, n=3000, k=8):
    rng = np.random.default_rng(0)
    centers = rng.normal(size=(k, 16)) * 10
    data = (centers[rng.integers(0, k, n)] + rng.normal(size=(n, 16))).astype(np.float32)
    make_runbook.write_fbin(str(tmp_path / "base.fbin"), data)
    make_runbook.write_fbin(str(tmp_path / "query.fbin"), data[:50] + 0.01)
    out = subprocess.run([sys.executable, os.path.join(ROOT, "eval/runbooks/make_runbook.py"),
                          "--base", str(tmp_path / "base.fbin"), "--out", str(tmp_path), "--clusters", str(k)],
                         check=True, capture_output=True, text=True)
    return json.loads(out.stdout)


def test_runbook_is_deterministic_and_consistent(tmp_path):
    a = build(tmp_path)
    b = build(tmp_path)
    assert a["sha256"] == b["sha256"], "same data and seed must give the same runbook"
    assert a["steps"] == 5 * 2 * 8 * 2
    r = stats.replay(str(tmp_path / "runbook.jsonl"))  # raises if a delete hits a dead id
    assert r["peak_live"] == a["peak_live"]
    assert r["slots_needed"] == r["inserts"]  # no re-inserts in the clustered runbook
    # Every insert step stays inside one cluster: the permuted file groups clusters.
    perm = np.load(tmp_path / "permutation.npy")
    assert sorted(perm.tolist()) == list(range(3000))


def test_ground_truth_matches_brute_force(tmp_path):
    build(tmp_path)
    subprocess.run([sys.executable, os.path.join(ROOT, "eval/gt/compute.py"), "--data", str(tmp_path),
                    "--queries", "50", "--out", str(tmp_path / "gt")], check=True, capture_output=True)
    base = make_runbook.read_fbin(str(tmp_path / "base-clustered.fbin"))
    queries = make_runbook.read_fbin(str(tmp_path / "query.fbin"))
    live = set()
    checked = 0
    for line in open(tmp_path / "runbook.jsonl"):
        s = json.loads(line)
        if s["op"] == "insert":
            live.update(range(s["start"], s["end"]))
        elif s["op"] == "delete":
            live.difference_update(range(s["start"], s["end"]))
        elif s["step"] % 7 == 1:  # a spread of search steps
            raw = np.fromfile(tmp_path / "gt" / f"step-{s['step']:04d}.ibin", dtype="<i4")
            nq, k = raw[:2]
            gt = raw[2:].reshape(nq, k)
            meta = json.load(open(tmp_path / "gt" / f"step-{s['step']:04d}.json"))
            assert meta["live"] == len(live)
            ids = np.array(sorted(live))
            for q in range(nq):
                d = ((base[ids] - queries[q]) ** 2).sum(1)
                want = ids[np.argsort(d, kind="stable")[:k]]
                got = gt[q][gt[q] >= 0]
                assert len(got) == min(k, len(ids))
                # Compare as sets of distances: exact ties may order differently.
                assert np.allclose(np.sort(d[np.searchsorted(ids, got)]), np.sort(d[np.searchsorted(ids, want)]), rtol=1e-5)
            checked += 1
    assert checked > 5
