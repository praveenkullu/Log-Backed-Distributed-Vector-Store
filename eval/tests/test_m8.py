"""M8 baselines end to end on a small synthetic dataset, plus the recall definition and the
schema validator. No download, no cluster."""

import json
import os
import subprocess
import sys

import numpy as np
import pytest

ROOT = os.path.join(os.path.dirname(__file__), "..", "..")
sys.path.insert(0, os.path.join(ROOT, "eval"))
sys.path.insert(0, os.path.join(ROOT, "eval", "baselines"))
from test_m7 import build  # noqa: E402

import common  # noqa: E402
from driverlib import writers  # noqa: E402


@pytest.fixture(scope="module")
def dataset(tmp_path_factory):
    d = tmp_path_factory.mktemp("data")
    build(d)
    subprocess.run([sys.executable, os.path.join(ROOT, "eval/gt/compute.py"), "--data", str(d),
                    "--queries", "50", "--out", str(d / "gt")], check=True, capture_output=True)
    return d


def run(script, dataset, out, *extra):
    p = subprocess.run([sys.executable, os.path.join(ROOT, "eval/baselines", script), "--profile", "single",
                        "--data", str(dataset), "--gt", str(dataset / "gt"), "--runs", "1", "--out", str(out), *extra],
                       check=True, capture_output=True, text=True)
    return [line for line in p.stdout.splitlines() if line.strip()]


def steps(run_dir):
    return writers.read_jsonl(os.path.join(run_dir, "steps.jsonl"))


def mean_recall(run_dir):
    r = [s["recall_at_10"] for s in steps(run_dir) if s["recall_at_10"] is not None]
    return sum(r) / len(r)


def test_recall_definition():
    gt = np.array([[1, 2, 3, -1], [-1, -1, -1, -1]])
    assert common.recall_at_k([[3, 2, 9], [5]], gt, k=4) == pytest.approx(2 / 3)
    assert common.recall_at_k([[], []], np.full((2, 3), -1), k=3) == 1.0


def test_baselines_end_to_end(dataset, tmp_path):
    single = run("single_node.py", dataset, tmp_path)[-1]
    rebuilds = run("rebuild.py", dataset, tmp_path, "--intervals", "8,32")
    assert len(rebuilds) == 2
    for d in [single, *rebuilds]:
        writers.validate_run(d)  # raises on any schema problem
        m = json.load(open(os.path.join(d, "manifest.json")))
        assert m["finished_utc"] and m["topology"]["placement_mode"] == "none"
        assert {s["step"] for s in steps(d)} == set(range(160))
    # Pre-registered shape: single node is the upper bound; rebuild loses recall between
    # rebuilds, and more so with a longer interval.
    assert mean_recall(single) > 0.9
    assert mean_recall(single) > mean_recall(rebuilds[0]) > mean_recall(rebuilds[1])
    lat = writers.read_jsonl(os.path.join(single, "latency.jsonl"))
    assert len(lat) == 80 * 50 and all(r["latency_us"] >= 0 for r in lat)


def test_search_every_writes_nulls(dataset, tmp_path):
    d = run("single_node.py", dataset, tmp_path, "--search-every", "4")[-1]
    searched = [s for s in steps(d) if s["op"] == "search"]
    assert sum(s["recall_at_10"] is not None for s in searched) == 20
    assert all(s["n"] == 0 for s in searched if s["recall_at_10"] is None)


def test_validator_catches_corruption(dataset, tmp_path):
    d = run("single_node.py", dataset, tmp_path)[-1]
    path = os.path.join(d, "steps.jsonl")
    lines = open(path).read().splitlines()
    rec = json.loads(lines[3])
    rec["recal_at_10"] = rec.pop("recall_at_10")  # the misspelling the brief warns about
    lines[3] = json.dumps(rec)
    open(path, "w").write("\n".join(lines) + "\n")
    with pytest.raises(writers.SchemaError, match="recal_at_10"):
        writers.validate_run(d)


def test_partial_last_line_is_tolerated(dataset, tmp_path):
    d = run("single_node.py", dataset, tmp_path)[-1]
    with open(os.path.join(d, "steps.jsonl"), "a") as f:
        f.write('{"step": 999, "op": "sea')  # killed mid-write
    writers.validate_run(d)


def test_hyperparameters_come_from_the_contract():
    assert common.system_index_params() == {"M": 16, "ef_construction": 200, "ef_search": 64}


def test_ef_search_override_is_recorded(dataset, tmp_path):
    d = run("single_node.py", dataset, tmp_path, "--ef-search", "128")[-1]
    m = json.load(open(os.path.join(d, "manifest.json")))
    assert m["config"]["VS_INDEX_EF_SEARCH"] == "128"
    assert m["notes"].startswith("ef-sweep control; ")
    default = run("single_node.py", dataset, tmp_path)[-1]
    m = json.load(open(os.path.join(default, "manifest.json")))
    assert m["config"]["VS_INDEX_EF_SEARCH"] == str(common.system_index_params()["ef_search"])
    assert "ef-sweep" not in m["notes"]
