import pytest

from ssilab import Commit, Database, Get, Put, WriteConflict, retry, run


@pytest.mark.parametrize("isolation", ["snapshot", "serializable"])
def test_lost_update_is_prevented(isolation):
    db = Database(isolation, {"balance": 100})
    out = run(
        [
            ("t1", Get("balance")),
            ("t2", Get("balance")),
            ("t1", Put("balance", lambda c: c["balance"] + 10)),
            ("t2", Put("balance", lambda c: c["balance"] + 20)),
            ("t1", Commit()),
            ("t2", Commit()),
        ],
        db,
    )
    assert out.committed == {"t1"}
    assert out.aborted == {"t2"}
    assert out.errors["t2"] == "WriteConflict"
    assert out.final == {"balance": 110}


def test_write_conflict_reports_key_and_sqlstate():
    db = Database(initial={"x": 0})
    a, b = db.begin(), db.begin()
    a.put("x", 1)
    b.put("x", 2)
    a.commit()
    with pytest.raises(WriteConflict) as info:
        b.commit()
    assert info.value.key == "x"
    assert info.value.sqlstate == "40001"
    assert b.status == "aborted"
    assert db.stats.write_conflicts == 1


def test_non_overlapping_writers_both_commit():
    db = Database(initial={"x": 0})
    a = db.begin()
    a.put("x", 1)
    a.commit()
    b = db.begin()  # snapshot taken after a committed
    b.put("x", 2)
    b.commit()
    assert db.snapshot() == {"x": 2}


DOCTORS = [
    ("alice", Get("oncall:alice")),
    ("alice", Get("oncall:bob")),
    ("bob", Get("oncall:alice")),
    ("bob", Get("oncall:bob")),
    ("alice", Put("oncall:alice", 0, when=lambda c: c["oncall:alice"] + c["oncall:bob"] >= 2)),
    ("bob", Put("oncall:bob", 0, when=lambda c: c["oncall:alice"] + c["oncall:bob"] >= 2)),
    ("alice", Commit()),
    ("bob", Commit()),
]


def test_write_skew_is_allowed_under_snapshot_isolation():
    db = Database("snapshot", {"oncall:alice": 1, "oncall:bob": 1})
    out = run(DOCTORS, db)
    assert out.committed == {"alice", "bob"}
    assert out.final == {"oncall:alice": 0, "oncall:bob": 0}  # nobody on call


def test_retry_reruns_until_commit():
    db = Database(initial={"n": 0})
    interloper = db.begin()
    calls = []

    def increment(tx):
        calls.append(tx.id)
        value = tx.get("n")
        if len(calls) == 1:
            interloper.put("n", 100)
            interloper.commit()
        tx.put("n", value + 1)

    retry(db, increment)
    assert db.snapshot() == {"n": 101}
    assert len(calls) == 2
    assert db.stats.retries == 1


def test_retry_gives_up_after_max_attempts():
    db = Database(initial={"n": 0})

    def always_conflicts(tx):
        tx.get("n")
        other = db.begin()
        other.put("n", tx.id)
        other.commit()
        tx.put("n", -1)

    with pytest.raises(WriteConflict):
        db.run(always_conflicts, max_attempts=3)
    assert db.stats.retries == 2
