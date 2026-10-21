import os
import sys

import numpy as np
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from store import AtCapacity, NotFound, Params, Store  # noqa: E402

DIM = 16


def make(max_elements=1000, metric="l2"):
    return Store(Params(dim=DIM, metric=metric, m=16, ef_construction=100, max_elements=max_elements))


def rand(n, seed=0):
    return np.random.default_rng(seed).random((n, DIM), dtype=np.float32)


def ids(n, start=0):
    return np.arange(start, start + n, dtype=np.uint64)


def test_nearest_first_and_self_match():
    s = make()
    v = rand(200)
    s.add_batch("ns", ids(200), v)
    got, d = s.search("ns", v[17], 10, 64)
    assert got[0] == 17
    assert list(d) == sorted(d)


def test_k_larger_than_live_returns_all_live():
    s = make()
    s.add_batch("ns", ids(3), rand(3))
    s.mark_delete("ns", 1)
    got, _ = s.search("ns", rand(1, 9)[0], 10, 64)
    assert sorted(got.tolist()) == [0, 2]


def test_delete_unknown_raises_and_double_delete_is_idempotent():
    s = make()
    s.add_batch("ns", ids(2), rand(2))
    with pytest.raises(NotFound):
        s.mark_delete("ns", 5)
    with pytest.raises(NotFound):
        s.mark_delete("other", 0)
    s.mark_delete("ns", 0)
    s.mark_delete("ns", 0)
    assert s.stats()["tombstoned"] == 1


def test_insert_delete_reinsert_finds_new_vector_not_old():
    s = make()
    v = rand(50)
    s.add_batch("ns", ids(50), v)
    s.mark_delete("ns", 7)
    new = np.full((1, DIM), 5.0, dtype=np.float32)  # far from every random vector in [0, 1)
    s.add_batch("ns", np.array([7], dtype=np.uint64), new)
    got, _ = s.search("ns", new[0], 1, 64)
    assert got[0] == 7
    near_old, _ = s.search("ns", v[7], 5, 64)
    assert 7 not in near_old.tolist()
    assert s.stats() == {"live": 50, "tombstoned": 0, "capacity": 1000, "dim": DIM}


def test_capacity_counts_tombstones_and_is_all_or_nothing():
    s = make(max_elements=10)
    v = rand(12)
    s.add_batch("a", ids(6), v[:6])
    s.add_batch("b", ids(4), v[6:10])
    with pytest.raises(AtCapacity):
        s.add_batch("a", ids(2, 100), v[10:12])
    assert s.stats()["live"] == 10
    s.mark_delete("a", 0)
    with pytest.raises(AtCapacity):
        s.add_batch("a", ids(1, 100), v[10:11])
    s.add_batch("a", ids(1, 0), v[10:11])  # re-adding a tombstoned id reuses its slot


def test_growth_past_initial_namespace_capacity():
    s = make(max_elements=5000)
    v = rand(3000)
    for i in range(0, 3000, 500):
        s.add_batch("ns", ids(500, i), v[i:i + 500])
    assert s.stats()["live"] == 3000
    got, _ = s.search("ns", v[2999], 1, 64)
    assert got[0] == 2999


def test_duplicate_ids_in_one_batch_keep_last():
    s = make()
    v = rand(3)
    s.add_batch("ns", np.array([1, 1, 2], dtype=np.uint64), v)
    assert s.stats()["live"] == 2
    got, _ = s.search("ns", v[1], 1, 64)
    assert got[0] == 1


def test_snapshot_load_round_trip(tmp_path):
    s = make()
    v = rand(300)
    s.add_batch("ns", ids(300), v)
    s.add_batch("other", ids(5), v[:5])
    for i in (3, 30, 99):
        s.mark_delete("ns", i)
    s.snapshot(str(tmp_path))
    t = make()
    t.load(str(tmp_path))
    assert s.stats() == t.stats()
    for q in rand(20, 4):
        assert s.search("ns", q, 10, 64)[0].tolist() == t.search("ns", q, 10, 64)[0].tolist()
    with pytest.raises(NotFound):
        t.mark_delete("ns", 1000)
    t.mark_delete("ns", 3)  # still a tombstone after Load: idempotent, not NotFound


def test_load_refuses_incomplete_or_mismatched_snapshot(tmp_path):
    with pytest.raises(FileNotFoundError):
        make().load(str(tmp_path))
    s = make()
    s.add_batch("ns", ids(2), rand(2))
    s.snapshot(str(tmp_path))
    other = Store(Params(dim=8, metric="l2", m=16, ef_construction=100, max_elements=10))
    with pytest.raises(ValueError):
        other.load(str(tmp_path))


def test_recall_against_brute_force():
    s = make(max_elements=5000)
    v = rand(5000, 1)
    s.add_batch("ns", ids(5000), v)
    q = rand(100, 2)
    hits = 0
    for x in q:
        truth = set(np.argsort(((v - x) ** 2).sum(1))[:10].tolist())
        hits += len(truth & set(s.search("ns", x, 10, 64)[0].tolist()))
    assert hits / 1000 >= 0.95


@pytest.mark.parametrize("metric", ["ip", "cosine"])
def test_other_metrics(metric):
    s = make(metric=metric)
    s.add_batch("ns", ids(3), np.array([[0.9] + [0] * (DIM - 1), [5] + [0] * (DIM - 1), [0, 1] + [0] * (DIM - 2)], dtype=np.float32))
    got, _ = s.search("ns", np.array([1] + [0] * (DIM - 1), dtype=np.float32), 1, 64)
    assert got[0] in ({1} if metric == "ip" else {0, 1})
