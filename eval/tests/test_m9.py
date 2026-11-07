"""M9 driver against the fake router: the runbook loop, recall, router errors, F2 probes, F3
sampling, partial runs, and the validator. No cluster, no Docker, no download."""

import json
import os
import subprocess
import sys
import time

import grpc
import numpy as np
import pytest

ROOT = os.path.join(os.path.dirname(__file__), "..", "..")
sys.path.insert(0, os.path.join(ROOT, "eval"))
sys.path.insert(0, os.path.join(ROOT, "eval", "baselines"))
from test_m7 import build  # noqa: E402

import common  # noqa: E402
import driver  # noqa: E402
from driverlib import client, manifest, placement, recovery, writers  # noqa: E402
from driverlib.fakerouter import FakeCluster  # noqa: E402
from driverlib.runner import Target  # noqa: E402

PARTITIONS, SHARDS = 8, 2


@pytest.fixture(scope="module")
def dataset(tmp_path_factory):
    d = tmp_path_factory.mktemp("data")
    build(d)
    subprocess.run([sys.executable, os.path.join(ROOT, "eval/gt/compute.py"), "--data", str(d),
                    "--queries", "50", "--out", str(d / "gt")], check=True, capture_output=True)
    return d


def base_of(dataset):
    return common.read_fbin(str(dataset / "base-clustered.fbin"))


class Fakes:
    """connect() for driver.main: a fresh FakeCluster per run, tuned by `setup`."""

    def __init__(self, base, setup=lambda fc: None):
        self.base, self.setup, self.clusters = base, setup, []

    def __call__(self, args, cfg, run_idx):
        fc = FakeCluster(self.base, partitions=PARTITIONS, shards=SHARDS)
        self.setup(fc)
        self.clusters.append(fc)
        t = Target(client.Router(fc.addr, 5.0), client.Offsets({"fake": fc.addr}, 5.0), fc.producer(),
                   args.ns, args.ef_search, args.min_coverage, 10.0)
        return t, fc.producer()

    def close(self):
        for fc in self.clusters:
            fc.close()


def run_driver(dataset, tmp_path, fakes, *extra):
    try:
        return driver.main(["--profile", "single", "--data", str(dataset), "--out", str(tmp_path), *extra],
                           connect=fakes)
    finally:
        fakes.close()


def records(d, name):
    return writers.read_jsonl(os.path.join(d, name))


class ExactWithout:
    """M8 Engine: exact search, ties by id, over everything except some partitions. The fake
    router with those shards down must give exactly this recall."""

    def __init__(self, missing):
        self.missing, self.live = set(missing), {}

    def insert(self, ids, vecs):
        for i, v in zip(ids.tolist(), vecs):
            if placement.hash_partition("default", i, PARTITIONS) not in self.missing:
                self.live[i] = v

    def delete(self, ids):
        for i in ids.tolist():
            self.live.pop(i, None)

    def after_step(self, step):
        pass

    def search(self, q, k):
        if not self.live:
            return []
        ids = np.array(list(self.live))
        d = ((np.stack(list(self.live.values())) - q) ** 2).sum(1)
        return ids[np.lexsort((ids, d))][:k].tolist()


def test_hash_matches_go_golden_values():
    # internal/placement/placement_test.go asserts the same table.
    for ns, id_, want in [("default", 0, 34), ("default", 1, 21), ("default", 123456789, 29),
                          ("tenant-b", 42, 28), ("", 18446744073709551615, 50)]:
        assert placement.hash_partition(ns, id_, 64) == want


def test_f1_end_to_end_and_recall_matches_m8(dataset, tmp_path):
    def setup(fc):
        fc.lag_s = 0.002  # writes are not instantly visible: the barrier must wait for them
        fc.down_shards = {1}

    dirs = run_driver(dataset, tmp_path, Fakes(base_of(dataset), setup), "--figure", "f1", "--gt",
                      str(dataset / "gt"), "--runs", "2", "--reset-cmd", "true")
    assert len(dirs) == 2
    missing = [p for p in range(PARTITIONS) if p % SHARDS == 1]
    want_dir = common.execute(ExactWithout(missing), data_dir=str(dataset), gt_dir=str(dataset / "gt"),
                              out_dir=str(tmp_path / "m8"), profile="single", system="baseline_single_node",
                              notes="reference")
    want = {s["step"]: s["recall_at_10"] for s in records(want_dir, "steps.jsonl")}
    for d in dirs:
        writers.validate_run(d)
        m = json.load(open(os.path.join(d, "manifest.json")))
        assert m["system"] == "system" and m["finished_utc"] and m["topology"]["placement_mode"] == "hash"
        assert m["config"]["VS_PROFILE"] == "single" and m["hosts"][0]["role"] == "all"
        steps = records(d, "steps.jsonl")
        assert [s["step"] for s in steps] == list(range(160))
        got = {s["step"]: s["recall_at_10"] for s in steps}
        assert got.keys() == want.keys()
        for k in got:
            assert got[k] == pytest.approx(want[k], abs=1e-12) if want[k] is not None else got[k] is None
        searched = [s for s in steps if s["op"] == "search"]
        assert all(s["coverage"] == 0.5 and s["missing_partitions"] == missing and s["shards_reachable"] == 1
                   for s in searched)
        lat = records(d, "latency.jsonl")
        assert len(lat) == 80 * 50 and all(r["degraded"] and r["shards_touched"] == SHARDS for r in lat)
        # ADR-006: the step's recall is the mean of the per-query values.
        by_step = {}
        for r in lat:
            if r["recall_at_10"] is not None:
                by_step.setdefault(r["step"], []).append(r["recall_at_10"])
        for s in searched:
            if s["step"] in by_step:
                assert s["recall_at_10"] == pytest.approx(np.mean(by_step[s["step"]]))


def test_without_barrier_recall_sees_the_lag(dataset, tmp_path):
    def setup(fc):
        fc.lag_s = 60.0  # nothing is ever applied within the run

    (d,) = run_driver(dataset, tmp_path, Fakes(base_of(dataset), setup), "--figure", "smoke", "--gt",
                      str(dataset / "gt"), "--no-barrier", "--slice", "20")
    rec = [s["recall_at_10"] for s in records(d, "steps.jsonl") if s["recall_at_10"] is not None]
    assert rec and all(r == 0.0 for r in rec)


def test_router_errors_are_recorded_not_fatal(dataset, tmp_path):
    codes = [grpc.StatusCode.FAILED_PRECONDITION, grpc.StatusCode.UNAVAILABLE] * 5

    def setup(fc):
        fc.errors.extend(codes)

    (d,) = run_driver(dataset, tmp_path, Fakes(base_of(dataset), setup), "--figure", "f1", "--gt",
                      str(dataset / "gt"), "--slice", "40")
    writers.validate_run(d)
    lat = records(d, "latency.jsonl")
    failed = [r for r in lat if r["shards_touched"] == 0]
    assert len(failed) == len(codes)
    assert sorted(r["coverage"] for r in failed) == [0.0] * 5 + [0.5] * 5  # CoverageDetail was read
    assert all(r["degraded"] for r in failed)
    assert "router errors" in open(os.path.join(d, "driver.log")).read()


class Interrupting(Fakes):
    """Ctrl-C arrives at the driver after `after` searches."""

    def __init__(self, base, after):
        super().__init__(base)
        self.after = after

    def __call__(self, args, cfg, run_idx):
        t, bg = super().__call__(args, cfg, run_idx)
        search, calls = t.router.search, [0]

        def interrupted(*a, **kw):
            calls[0] += 1
            if calls[0] > self.after:
                raise KeyboardInterrupt
            return search(*a, **kw)
        t.router.search = interrupted
        return t, bg


def test_interrupted_run_leaves_usable_partial_results(dataset, tmp_path):
    with pytest.raises(KeyboardInterrupt):
        run_driver(dataset, tmp_path, Interrupting(base_of(dataset), 300), "--figure", "f1", "--gt", str(dataset / "gt"))
    (d,) = [os.path.join(tmp_path, x) for x in os.listdir(tmp_path)]
    m = json.load(open(os.path.join(d, "manifest.json")))
    assert "finished_utc" not in m
    writers.validate_run(d)  # partial, but every line written is valid
    assert len(records(d, "latency.jsonl")) >= 300


def test_validator_catches_corrupted_driver_output(dataset, tmp_path):
    (d,) = run_driver(dataset, tmp_path, Fakes(base_of(dataset)), "--figure", "smoke", "--gt",
                      str(dataset / "gt"), "--slice", "10")
    path = os.path.join(d, "latency.jsonl")
    lines = open(path).read().splitlines()
    rec = json.loads(lines[0])
    rec["latency_ms"] = rec.pop("latency_us")
    lines[0] = json.dumps(rec)
    open(path, "w").write("\n".join(lines) + "\n")
    with pytest.raises(writers.SchemaError, match="latency_ms"):
        writers.validate_run(d)


def test_f2_probe_reports_injected_lag(dataset, tmp_path):
    def setup(fc):
        fc.lag_s, fc.search_lag_s = 0.05, 0.03

    (d,) = run_driver(dataset, tmp_path, Fakes(base_of(dataset), setup), "--figure", "f2", "--preload", "500",
                      "--insert-rates", "0,200", "--probes", "8", "--probe-gap-s", "0", "--probe-timeout-s", "5")
    writers.validate_run(d)
    fr = records(d, "freshness.jsonl")
    assert [r["probe_idx"] for r in fr] == list(range(16))
    assert not any(r["timed_out"] for r in fr)
    inc = np.array([r["inclusion_lag_us"] for r in fr]) / 1000
    ret = np.array([r["retrievability_lag_us"] for r in fr]) / 1000
    assert 50 <= np.median(inc) < 70, inc
    assert 80 <= np.median(ret) < 100, ret
    assert (ret >= inc).all()
    assert [r["insert_rate"] for r in fr] == [0.0] * 8 + [200.0] * 8
    assert fr[-1]["graph_size"] > fr[8]["graph_size"] > 500  # background inserts grow the graph


def test_inclusion_asks_only_the_partition_owners():
    """F2 inclusion: after one discovery poll, only replicas owning the partition are asked, and
    the first one past the offset ends the check (a full poll made inclusion one cycle late)."""
    held = {"shard-0-r0": {0: 5, 1: 5}, "shard-0-r1": {0: 7, 1: 7}, "shard-1-r0": {2: 9}, "shard-1-r1": {2: 9}}
    asked = []
    off = client.Offsets({n: "unused" for n in held}, 1.0)
    off._applied = lambda name: asked.append(name) or held[name]
    assert off.applied_past(0, 6)                      # discovery: polls all four
    assert len(asked) == 4
    asked.clear()
    assert not off.applied_past(0, 7)                  # nobody past 7: both owners, nobody else
    assert asked == ["shard-0-r0", "shard-0-r1"]
    asked.clear()
    held["shard-0-r0"][0] = 8
    assert off.applied_past(0, 7) and asked == ["shard-0-r0"]   # stops at the first owner past it
    assert not client.Offsets({}, 1.0).applied_past(3, 0)       # no owner reachable: not included


def test_f2_fails_when_background_inserts_run_out(dataset, tmp_path):
    """Probes after the inserter runs out of ids would be labelled with a rate they never saw."""
    with pytest.raises(RuntimeError, match="ran out of ids"):
        run_driver(dataset, tmp_path, Fakes(base_of(dataset)), "--figure", "f2", "--preload", "2900",
                   "--insert-rates", "20000", "--probes", "40", "--probe-gap-s", "0.05", "--probe-timeout-s", "5")


def test_f2_timeouts_are_recorded_not_dropped(dataset, tmp_path):
    def setup(fc):
        fc.lag_s = 60.0

    (d,) = run_driver(dataset, tmp_path, Fakes(base_of(dataset), setup), "--figure", "f2", "--probes", "3",
                      "--probe-gap-s", "0", "--probe-timeout-s", "0.2", "--allow-nonempty")
    fr = records(d, "freshness.jsonl")
    assert len(fr) == 3 and all(r["timed_out"] for r in fr)
    assert all(r["inclusion_lag_us"] is None and r["retrievability_lag_us"] is None for r in fr)


def test_recovery_sampling(tmp_path):
    w = writers.RunWriter(str(tmp_path / "run"))
    state = {"n": 0}

    def poll():
        state["n"] += 1
        return None if state["n"] < 3 else {0: min(100, 20 * state["n"]), 1: 50}

    recalls = iter([0.0, 0.5, 0.95])

    def recall():
        time.sleep(0.01)
        return next(recalls, 0.99)

    out = recovery.sample_recovery(w, mode="checkpoint_tail", poll=poll, target={0: 100, 1: 50}, index_size=150,
                                   recall=recall, recall_target=0.98, t0_us=client.mono_us(),
                                   period_s=0.001, recall_every_s=0)
    w.close()
    rec = records(w.dir, "recovery.jsonl")
    for r in rec:
        writers.validate_record("recovery.jsonl", r, "recovery")
    assert rec[0]["applied_offset"] == 0 and rec[-1]["applied_offset"] == rec[-1]["target_offset"] == 150
    first_caught = next(i for i, r in enumerate(rec) if r["caught_up"])
    assert rec[first_caught - 1]["applied_offset"] < 150 <= rec[first_caught]["applied_offset"]
    assert out["caught_up_us"] is not None and out["recall_met_us"] is not None
    assert rec[-1]["caught_up"] and rec[-1]["recall_target_met"]


def test_slow_recall_does_not_stall_offset_sampling(tmp_path):
    """A recall sample that takes long (a busy replaying replica) must not hold up offset
    sampling, and its value is stamped when it completes, never when it started."""
    w = writers.RunWriter(str(tmp_path / "run"))
    t0 = client.mono_us()
    state = {"n": 0}

    def poll():
        state["n"] += 1
        return {0: min(100, state["n"])}

    def slow_recall():
        time.sleep(0.5)
        return 0.99

    out = recovery.sample_recovery(w, mode="full_replay", poll=poll, target={0: 100}, index_size=100,
                                   recall=slow_recall, recall_target=0.9, t0_us=t0, period_s=0.002,
                                   recall_every_s=0)
    w.close()
    rec = records(w.dir, "recovery.jsonl")
    assert out["caught_up_us"] < 400_000          # offsets kept being sampled during the slow recall
    assert out["recall_met_us"] >= 500_000        # the first recall finished after 0.5 s
    first = next(r for r in rec if r["recall_at_10"] is not None)
    assert first["t_us"] >= 500_000


def test_exact_gt_matches_m7_ground_truth(dataset):
    base = base_of(dataset)
    queries = common.read_fbin(str(dataset / "query.fbin"))[:50]
    step = next(s for s in common.runbook(str(dataset / "runbook.jsonl")) if s["op"] == "search")["step"]
    live = np.concatenate([np.arange(s["start"], s["end"]) for s in common.runbook(str(dataset / "runbook.jsonl"))
                           if s["op"] == "insert" and s["step"] < step])
    got = recovery.exact_gt(live, base[live], queries)
    assert common.recall_at_k(got.tolist(), common.read_gt(str(dataset / "gt"), step)) == 1.0


def test_resolved_config_rejects_unknown_keys():
    cfg = manifest.resolved_config({"VS_PROFILE": "lan"})
    assert cfg["VS_PROFILE"] == "lan" and cfg["VS_PARTITIONS"] == "64" and len(cfg) == 31
    with pytest.raises(ValueError, match="VS_PARTITONS"):
        manifest.resolved_config({"VS_PARTITONS": "8"})


def test_runs_need_a_reset(dataset, tmp_path):
    with pytest.raises(SystemExit):
        driver.parse(["--profile", "single", "--figure", "f1", "--data", str(dataset), "--gt", "x", "--runs", "3"])


def test_barrier_skips_partitions_with_no_reachable_owner():
    class Polled(client.Offsets):
        def poll(self):
            return {"shard-0-r0": {0: 5, 2: 5}}  # shard-1 (partitions 1, 3) is entirely down

    Polled({}, 1.0).wait_applied({0: 5, 1: 9, 2: 5, 3: 9}, timeout_s=0.5)
    with pytest.raises(TimeoutError):
        Polled({}, 1.0).wait_applied({0: 6}, timeout_s=0.1)
