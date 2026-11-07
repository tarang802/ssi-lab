import random

from hypothesis import given, settings

from ssilab import (
    Begin,
    Commit,
    Database,
    Get,
    KeyRange,
    Put,
    ScanRange,
    SerializationFailure,
    oracle,
    run,
)
from ssilab.schedules import DEFAULT_INITIAL, generate

from .strategies import schedules
from .test_write_conflicts import DOCTORS


def test_write_skew_is_prevented_under_ssi():
    db = Database("serializable", {"oncall:alice": 1, "oncall:bob": 1})
    out = run(DOCTORS, db)
    assert out.committed == {"alice"}
    assert out.aborted == {"bob"}
    assert out.errors["bob"] == "SerializationFailure"
    assert out.final == {"oncall:alice": 0, "oncall:bob": 1}
    assert oracle.check(db.history)


def test_aborted_doctor_succeeds_on_retry_without_breaking_the_invariant():
    db = Database("serializable", {"oncall:alice": 1, "oncall:bob": 1})
    run(DOCTORS, db)

    def go_off_call(tx):
        if tx.get("oncall:alice") + tx.get("oncall:bob") >= 2:
            tx.put("oncall:bob", 0)

    db.run(go_off_call)
    assert db.snapshot() == {"oncall:alice": 0, "oncall:bob": 1}


def test_serialization_failure_maps_to_sqlstate_40001():
    db = Database("serializable", {"x": 0, "y": 0})
    a, b = db.begin(), db.begin()
    a.get("x")
    b.get("y")
    a.put("y", 1)
    b.put("x", 1)
    a.commit()
    try:
        b.commit()
    except SerializationFailure as exc:
        assert exc.sqlstate == "40001"
        assert exc.txn_id == b.id
    else:
        raise AssertionError("expected SerializationFailure")


def test_conflict_flags_are_set():
    db = Database("serializable", {"x": 0, "y": 0})
    a, b = db.begin(), db.begin()
    a.get("x")
    b.put("x", 1)
    b.commit()
    assert a.out_conflict and not a.in_conflict
    assert b.in_conflict and not b.out_conflict


def test_phantom_is_prevented_by_scan_predicates():
    rooms = KeyRange.prefix("booking:room1:")
    free = lambda c: not c[rooms]  # noqa: E731
    steps = [
        ("t1", ScanRange(rooms)),
        ("t2", ScanRange(rooms)),
        ("t1", Put("booking:room1:t1", 1, when=free)),
        ("t2", Put("booking:room1:t2", 1, when=free)),
        ("t1", Commit()),
        ("t2", Commit()),
    ]
    si = run(steps, Database("snapshot", {}))
    assert si.committed == {"t1", "t2"}  # double booking
    db = Database("serializable", {})
    ssi = run(steps, db)
    assert ssi.committed == {"t1"}
    assert ssi.final == {"booking:room1:t1": 1}
    assert oracle.check(db.history)


def test_insert_outside_scanned_range_does_not_conflict():
    rooms = KeyRange.prefix("booking:room1:")
    db = Database("serializable", {})
    out = run(
        [
            ("t1", ScanRange(rooms)),
            ("t2", ScanRange(KeyRange.prefix("booking:room2:"))),
            ("t1", Put("booking:room1:t1", 1)),
            ("t2", Put("booking:room2:t2", 1)),
            ("t1", Commit()),
            ("t2", Commit()),
        ],
        db,
    )
    assert out.committed == {"t1", "t2"}


READ_ONLY_ANOMALY = [
    # Fekete, O'Neil & O'Neil (2004): checking x, savings y.
    ("withdraw", Get("x")),
    ("withdraw", Get("y")),
    ("deposit", Get("y")),
    ("deposit", Put("y", lambda c: c["y"] + 20)),
    ("deposit", Commit()),
    ("report", Begin(read_only=True)),
    ("report", Get("x")),
    ("report", Get("y")),
    ("report", Commit()),
    # Withdraw 10; overdraft fee of 1 if the total would go negative.
    ("withdraw", Put("x", lambda c: c["x"] - 10 - (1 if c["x"] + c["y"] < 10 else 0))),
    ("withdraw", Commit()),
]


def test_read_only_anomaly_at_snapshot_isolation():
    db = Database("snapshot", {"x": 0, "y": 0})
    out = run(READ_ONLY_ANOMALY, db)
    assert out.committed == {"withdraw", "deposit", "report"}
    assert out.contexts["report"] == {"x": 0, "y": 20}
    assert out.final == {"x": -11, "y": 20}
    assert not oracle.check(db.history)


def test_read_only_anomaly_is_prevented_under_ssi():
    db = Database("serializable", {"x": 0, "y": 0})
    out = run(READ_ONLY_ANOMALY, db)
    assert out.committed == {"deposit", "report"}
    assert out.aborted == {"withdraw"}
    assert oracle.check(db.history)


def test_read_only_transaction_with_later_snapshot_is_not_a_false_positive():
    # The read-only reader took its snapshot before the out-edge's target
    # committed, so the structure cannot be part of a cycle.
    db = Database("serializable", {"x": 0, "y": 0})
    reader = db.begin(read_only=True)
    pivot = db.begin()
    writer = db.begin()
    pivot.get("y")
    writer.put("y", 1)
    writer.commit()  # pivot -> writer, writer committed first
    reader.get("x")
    pivot.put("x", 1)
    reader.commit()  # reader -> pivot, but writer committed after reader's snapshot
    pivot.commit()
    assert db.stats.serialization_failures == 0


def test_pivot_that_commits_before_its_out_edge_is_not_a_false_positive():
    # reader -> pivot -> out, but pivot committed before out did, so the
    # serial order reader, pivot, out explains everything.
    db = Database("serializable", {"x": 0, "y": 0})
    pivot = db.begin()
    pivot.get("y")
    out = db.begin()
    reader = db.begin()
    pivot.put("x", 1)
    pivot.commit()
    out.put("y", 1)
    out.commit()  # pivot -> out
    assert reader.get("x") == 0  # reader -> pivot
    reader.commit()
    assert db.stats.serialization_failures == 0
    assert oracle.check(db.history)


def test_committed_transactions_are_forgotten_once_nothing_overlaps():
    db = Database("serializable", {"x": 0})
    long = db.begin()
    for i in range(5):
        with db.begin() as tx:
            tx.put("x", i)
    assert len(db._ssi.tracked) == 6
    long.commit()
    assert db._ssi.tracked == {}
    assert db._ssi.sireads.records() == 0


@settings(max_examples=1500, deadline=None)
@given(schedules(min_txns=2, max_txns=5))
def test_ssi_histories_are_always_serializable(steps):
    db = Database("serializable", DEFAULT_INITIAL)
    run(steps, db)
    assert oracle.check(db.history)


def test_ssi_finds_no_violations_where_snapshot_isolation_does():
    rng = random.Random(11)
    si_violations = ssi_violations = 0
    for _ in range(1000):
        steps = generate(rng, n_txns=4, max_ops=4)
        si, ssi = Database("snapshot", DEFAULT_INITIAL), Database("serializable", DEFAULT_INITIAL)
        run(steps, si)
        run(steps, ssi)
        si_violations += not oracle.check(si.history)
        ssi_violations += not oracle.check(ssi.history)
    assert si_violations > 0
    assert ssi_violations == 0
