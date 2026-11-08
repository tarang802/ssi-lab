import pytest
from hypothesis import given, settings

from ssilab import Database, oracle, run
from ssilab.scenarios import LONG_READER
from ssilab.schedules import DEFAULT_INITIAL
from ssilab.ssi import SireadTable

from .strategies import schedules


@pytest.mark.parametrize("level", ["snapshot", "serializable"])
def test_long_reader_holds_back_version_cleanup(level):
    db = Database(level, LONG_READER.initial)
    reader = db.begin()
    assert reader.get("x") == 0
    for i in range(1, 4):
        with db.begin() as tx:
            tx.put("x", i)
    assert len(db.store.chain("x")) == 4  # reader can still see version 0
    assert reader.get("x") == 0
    reader.commit()
    assert [v.value for v in db.store.chain("x")] == [3]
    assert db.stats.versions_pruned == 3


def test_vacuum_without_readers_keeps_only_latest():
    db = Database(initial={"x": 0}, auto_vacuum=False)
    for i in range(5):
        with db.begin() as tx:
            tx.put("x", i)
    assert len(db.store.chain("x")) == 6
    assert db.vacuum() == 5
    assert db.snapshot() == {"x": 4}


def test_siread_records_released_after_overlap_ends():
    db = Database("serializable", {"a": 0, "b": 0})
    early = db.begin()
    reader = db.begin()
    reader.get("a")
    reader.get("b")
    reader.commit()
    assert db.siread_records() == 2  # early still overlaps reader
    early.commit()
    assert db.siread_records() == 0


def test_cap_coarsens_keys_to_groups_then_relation():
    table = SireadTable(cap=2)
    table.add_key(1, "a:1")
    table.add_key(1, "a:2")
    assert table.records(1) == 2
    table.add_key(1, "a:3")  # over the cap: one group record
    assert table.records(1) == 1
    assert 1 in table.readers("a:99")
    table.add_key(1, "b:1")
    table.add_key(1, "c:1")  # groups a, b, c > cap: relation-wide
    assert table.records(1) == 1
    assert 1 in table.readers("zzz")
    table.release(1)
    assert table.records() == 0


def _coarse_false_positive(cap):
    db = Database("serializable", {"a:1": 0, "a:2": 0, "b:1": 0}, siread_cap=cap)
    t1, t2 = db.begin(), db.begin()
    t1.get("a:1")
    t1.get("a:2")
    t2.get("b:1")
    t2.put("a:3", 1)  # a key t1 never read, but in its group
    t2.commit()
    t1.put("b:1", 1)
    try:
        t1.commit()
    except Exception:
        pass
    return db


def test_coarse_tracking_causes_false_positive_aborts():
    exact = _coarse_false_positive(cap=None)
    coarse = _coarse_false_positive(cap=1)
    assert exact.stats.serialization_failures == 0
    assert coarse.stats.serialization_failures == 1
    assert oracle.check(exact.history)


@settings(max_examples=400, deadline=None)
@given(schedules(min_txns=2, max_txns=5))
def test_capped_ssi_is_still_serializable(steps):
    db = Database("serializable", DEFAULT_INITIAL, siread_cap=1)
    run(steps, db)
    assert oracle.check(db.history)
