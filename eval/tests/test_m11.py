"""M11 plots against the synthetic tree (eval/plots/testdata/): every figure renders, captions
name the profile and hardware, a broken results dir fails with a readable message, and nothing
under results/ is ever written."""

import hashlib
import json
import os
import shutil
import sys

import numpy as np
import pytest

ROOT = os.path.join(os.path.dirname(__file__), "..", "..")
sys.path.insert(0, os.path.join(ROOT, "eval"))
from plots import all as allfigs  # noqa: E402
from plots import common, f1, f2, f3, f4, f5, validate  # noqa: E402

TESTDATA = os.path.join(ROOT, "eval", "plots", "testdata")
FIGS = {"f1": f1, "f2": f2, "f3": f3, "f4": f4, "f5": f5}
# figure -> (file, field) a broken run is missing
BREAK = {"f1": ("latency.jsonl", "latency_us"), "f2": ("freshness.jsonl", "timed_out"),
         "f3": ("recovery.jsonl", "caught_up"), "f4": ("steps.jsonl", "shards_reachable"),
         "f5": ("latency.jsonl", "shards_touched")}


def runs_of(fig):
    return [d for d in sorted(os.listdir(TESTDATA)) if d.startswith(fig + "-")]


def tree_hash(path):
    h = hashlib.sha256()
    for dirpath, _, files in sorted(os.walk(path)):
        for f in sorted(files):
            p = os.path.join(dirpath, f)
            h.update(p.encode())
            h.update(open(p, "rb").read())
    return h.hexdigest()


def test_testdata_is_schema_valid():
    assert validate.main([TESTDATA]) == 0
    assert {d.split("-")[0] for d in os.listdir(TESTDATA)} == set(FIGS)


@pytest.mark.parametrize("fig", FIGS)
def test_figure_renders_from_testdata(fig, tmp_path):
    before = tree_hash(TESTDATA)
    assert FIGS[fig].main(["--results", TESTDATA, "--out", str(tmp_path)]) == 0
    for ext in ("pdf", "png", "caption.txt", "csv"):
        assert (tmp_path / f"{fig}.{ext}").stat().st_size > 0
    cap = (tmp_path / f"{fig}.caption.txt").read_text()
    assert "Profile S" in cap and "8 cores" in cap and "16 GB RAM" in cap and "SIFT 1M" in cap
    assert tree_hash(TESTDATA) == before  # plots never write to their input


def test_f5_states_fixed_core_caveat(tmp_path):
    f5.main(["--results", TESTDATA, "--out", str(tmp_path)])
    assert "fixed total cores" in (tmp_path / "f5.caption.txt").read_text()


def test_f4_reports_distribution(tmp_path):
    f4.main(["--results", TESTDATA, "--out", str(tmp_path)])
    rows = (tmp_path / "f4.csv").read_text().splitlines()
    hdr = rows[0].split(",")
    assert {"p10", "p50", "p90", "lost_med"} <= set(hdr)
    half = [dict(zip(hdr, r.split(","))) for r in rows[1:] if r.split(",")[2] == "0.5"]
    by = {r["placement"]: r for r in half}
    # synthetic centroid is bimodal: a wide p10–p90 and many lost queries; hash is narrow
    assert float(by["centroid"]["p90"]) - float(by["centroid"]["p10"]) > 0.8
    assert float(by["hash"]["p90"]) - float(by["hash"]["p10"]) < 0.3
    assert float(by["centroid"]["lost_med"]) > 0.3 > float(by["hash"]["lost_med"])


def test_f3_marks_crossover(tmp_path):
    f3.main(["--results", TESTDATA, "--out", str(tmp_path)])
    cross = [r for r in (tmp_path / "f3.csv").read_text().splitlines() if ",crossover," in r]
    assert len(cross) == 1
    x = float(cross[0].split(",")[3])
    assert 20_000 < x < 50_000  # synthetic lines: t = n/10k and t = 3 + n/50k cross at 37.5k
    assert "cross at" in (tmp_path / "f3.caption.txt").read_text()


@pytest.mark.parametrize("fig", FIGS)
def test_missing_field_fails_cleanly(fig, tmp_path, capsys):
    res = tmp_path / "results"
    for d in runs_of(fig):
        shutil.copytree(os.path.join(TESTDATA, d), res / d)
    fname, field = BREAK[fig]
    victim = res / runs_of(fig)[0] / fname
    lines = victim.read_text().splitlines()
    rec = json.loads(lines[1])
    del rec[field]
    lines[1] = json.dumps(rec)
    victim.write_text("\n".join(lines) + "\n")
    assert FIGS[fig].main(["--results", str(res), "--out", str(tmp_path / "out")]) == 2
    err = capsys.readouterr().err
    assert err.startswith("error: ") and repr(field) in err and fname in err and "Traceback" not in err
    assert validate.main([str(res)]) == 1


def test_f4_old_runs_without_per_query_recall(tmp_path, capsys):
    res = tmp_path / "results"
    d = runs_of("f4")[0]
    shutil.copytree(os.path.join(TESTDATA, d), res / d)
    lat = res / d / "latency.jsonl"
    recs = [json.loads(x) for x in lat.read_text().splitlines()]
    for rec in recs:
        del rec["recall_at_10"]  # a pre-ADR-006 run: valid, but F4 cannot use it
    lat.write_text("".join(json.dumps(r) + "\n" for r in recs))
    assert validate.main([str(res)]) == 0
    assert f4.main(["--results", str(res), "--out", str(tmp_path / "out")]) == 2
    assert "ADR-006" in capsys.readouterr().err


def test_partial_last_line_and_unfinished_runs(tmp_path, capsys):
    res = tmp_path / "results"
    for d in runs_of("f5"):
        shutil.copytree(os.path.join(TESTDATA, d), res / d)
    lat = res / runs_of("f5")[0] / "latency.jsonl"
    lat.write_text(lat.read_text() + '{"step": 7, "query_i')  # killed mid-write
    assert f5.main(["--results", str(res), "--out", str(tmp_path / "a")]) == 0
    man = res / runs_of("f5")[1] / "manifest.json"
    m = json.loads(man.read_text())
    del m["finished_utc"]
    man.write_text(json.dumps(m))
    assert f5.main(["--results", str(res), "--out", str(tmp_path / "b")]) == 0
    assert "skipping unfinished run" in capsys.readouterr().err
    assert f5.main(["--results", str(res), "--out", str(tmp_path / "c"), "--include-partial"]) == 0


def test_no_runs_is_an_error_not_an_empty_figure(tmp_path, capsys):
    assert f1.main(["--results", str(tmp_path), "--out", str(tmp_path / "out")]) == 2
    assert "no finished f1 runs" in capsys.readouterr().err


def test_fewer_than_three_runs_warns(tmp_path, capsys):
    res = tmp_path / "results"
    d = runs_of("f2")[0]
    shutil.copytree(os.path.join(TESTDATA, d), res / d)
    assert f2.main(["--results", str(res), "--out", str(tmp_path / "out")]) == 0
    assert "at least 3" in capsys.readouterr().err


def test_percentiles_from_raw_samples():
    p = common.percentiles(np.arange(1, 1001, dtype=float))
    assert p["p50"] == pytest.approx(500.5) and p["p99"] == pytest.approx(990.01)
    assert p["p999"] == pytest.approx(999.001)
    assert common.spread([3.0, 1.0, float("nan"), 2.0]) == (2.0, 1.0, 3.0)


def test_censored_percentile_keeps_timeouts():
    lags = np.array([1.0, 2.0, 3.0, np.inf])
    assert f2.censored_pct(lags, 50) == 2.0
    assert np.isinf(f2.censored_pct(lags, 99))  # the p99 lands on a timed-out probe
    assert np.isnan(f2.censored_pct(np.array([]), 50))


def test_noop_events_are_flagged(tmp_path):
    res = tmp_path / "results"
    for d in runs_of("f4"):
        shutil.copytree(os.path.join(TESTDATA, d), res / d)
        ev = res / d / "events.jsonl"
        ev.write_text(ev.read_text().replace('"docker_local"', '"noop"'))
    assert f4.main(["--results", str(res), "--out", str(tmp_path / "out")]) == 0
    assert "not a real fault" in (tmp_path / "out" / "f4.caption.txt").read_text()


def test_mixed_profiles_are_labelled(tmp_path):
    res = tmp_path / "results"
    for d in runs_of("f5"):
        shutil.copytree(os.path.join(TESTDATA, d), res / d)
    for d in runs_of("f5")[:6]:
        man = res / d / "manifest.json"
        m = json.loads(man.read_text())
        m["profile"] = "lan"
        man.write_text(json.dumps(m))
    assert f5.main(["--results", str(res), "--out", str(tmp_path / "out")]) == 0
    cap = (tmp_path / "out" / "f5.caption.txt").read_text()
    assert "Profile S" in cap and "Profile L" in cap
    assert "\nlan,hash," in (tmp_path / "out" / "f5.csv").read_text()


def test_all_draws_every_figure(tmp_path):
    assert allfigs.main(["--results", TESTDATA, "--out", str(tmp_path)]) == 0
    assert {p.name for p in tmp_path.glob("*.pdf")} == {f"{f}.pdf" for f in FIGS}


def test_testdata_is_reproducible(tmp_path, monkeypatch):
    from plots import make_testdata
    monkeypatch.setattr(make_testdata, "OUT", str(tmp_path / "td"))
    monkeypatch.setattr(make_testdata, "_seq", iter(range(10_000)))
    make_testdata.main()
    ours = sorted(os.listdir(tmp_path / "td"))
    assert ours == sorted(os.listdir(TESTDATA))
    for d in ours:
        for f in os.listdir(tmp_path / "td" / d):
            assert (tmp_path / "td" / d / f).read_bytes() == open(os.path.join(TESTDATA, d, f), "rb").read(), (d, f)


def _f1_tree(tmp_path, sweep_efs=(), sweep_system="baseline_single_node"):
    """The synthetic F1 runs (all at the contract ef 64), plus copies of the single-node runs
    relabelled to each efSearch in sweep_efs."""
    root = tmp_path / "res"
    root.mkdir()
    singles = []
    for d in runs_of("f1"):
        shutil.copytree(os.path.join(TESTDATA, d), root / d)
        m = json.load(open(root / d / "manifest.json"))
        m["config"]["VS_INDEX_EF_SEARCH"] = "64"
        json.dump(m, open(root / d / "manifest.json", "w"))
        if m["system"] == sweep_system:
            singles.append(d)
    for i, ef in enumerate(sweep_efs):
        for j, d in enumerate(singles):
            rid = f"f1-single-20260102t{i:02d}{j:02d}00z-0000000"
            shutil.copytree(root / d, root / rid)
            m = json.load(open(root / rid / "manifest.json"))
            m["run_id"], m["config"]["VS_INDEX_EF_SEARCH"] = rid, str(ef)
            json.dump(m, open(root / rid / "manifest.json", "w"))
    return root


def test_f1_ef_sweep_is_drawn_apart(tmp_path):
    root = _f1_tree(tmp_path, sweep_efs=(256, 512))
    out = tmp_path / "out"
    assert f1.main(["--results", str(root), "--out", str(out)]) == 0
    main = (out / "f1.csv").read_text().splitlines()
    assert [r.split(",")[2] for r in main[1:] if r.startswith("single-node")] == ["3"]  # sweep kept out
    rows = [r.split(",") for r in (out / "f1-efsweep.csv").read_text().splitlines()[1:]]
    assert [(r[0], r[2], r[3]) for r in rows] == [("single-node hnswlib", "64", "3"), ("single-node hnswlib", "256", "3"),
                                                  ("single-node hnswlib", "512", "3"), ("system (hash)", "64", "3")]
    assert "efSearch=64" in (out / "f1-efsweep.caption.txt").read_text()


def test_f1_without_sweep_writes_no_sweep_figure(tmp_path):
    out = tmp_path / "out"
    assert f1.main(["--results", str(_f1_tree(tmp_path)), "--out", str(out)]) == 0
    assert not (out / "f1-efsweep.csv").exists()


def test_f1_rejects_system_off_reference_ef(tmp_path, capsys):
    root = _f1_tree(tmp_path, sweep_efs=(256,), sweep_system="baseline_rebuild")
    assert f1.main(["--results", str(root), "--out", str(tmp_path / "out")]) == 2
    assert "F1 compares at 64" in capsys.readouterr().err
