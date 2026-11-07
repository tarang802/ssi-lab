import pytest

from ssilab import (
    Begin,
    Commit,
    Database,
    Get,
    KeyRange,
    Put,
    ReadOnlyTransaction,
    ScanRange,
    TransactionClosed,
    run,
)


@pytest.mark.parametrize("isolation", ["snapshot", "serializable"])
def test_no_dirty_reads(isolation):
    db = Database(isolation, {"x": 1})
    out = run(
        [
            ("w", Put("x", 2)),
            ("r", Get("x")),  # w has not committed
            ("w", Commit()),
            ("r", Commit()),
        ],
        db,
    )
    assert out.contexts["r"]["x"] == 1
    assert out.final == {"x": 2}


@pytest.mark.parametrize("isolation", ["snapshot", "serializable"])
def test_repeatable_reads(isolation):
    db = Database(isolation, {"x": 1})
    out = run(
        [
            ("r", Begin()),
            ("w", Put("x", 2)),
            ("w", Commit()),
            ("r", Get("x")),  # w committed after r's snapshot
            ("r", Commit()),
        ],
        db,
    )
    assert out.contexts["r"]["x"] == 1
    assert out.committed == {"r", "w"}


def test_read_own_writes():
    db = Database(initial={"x": 1})
    tx = db.begin()
    tx.put("x", 5)
    tx.put("y", 6)
    assert tx.get("x") == 5
    assert tx.scan(KeyRange("a")) == {"x": 5, "y": 6}
    tx.commit()
    assert db.snapshot() == {"x": 5, "y": 6}


def test_snapshot_sees_commits_before_begin():
    db = Database(initial={"x": 1})
    with db.begin() as tx:
        tx.put("x", 2)
    tx2 = db.begin()
    assert tx2.get("x") == 2


def test_missing_key_reads_none_and_scan_skips_invisible_inserts():
    db = Database(initial={"a": 1})
    reader = db.begin()
    with db.begin() as writer:
        writer.put("b", 2)
    assert reader.get("b") is None
    assert reader.scan(KeyRange("a", "z")) == {"a": 1}


def test_aborted_transaction_leaves_no_versions():
    db = Database(initial={"x": 1})
    before = db.store.version_count()
    tx = db.begin()
    tx.put("x", 99)
    tx.put("new", 1)
    tx.abort()
    assert db.store.version_count() == before
    assert db.snapshot() == {"x": 1}


def test_closed_transaction_rejects_operations():
    db = Database()
    tx = db.begin()
    tx.commit()
    with pytest.raises(TransactionClosed):
        tx.get("x")


def test_read_only_transaction_rejects_writes():
    db = Database()
    tx = db.begin(read_only=True)
    with pytest.raises(ReadOnlyTransaction):
        tx.put("x", 1)


def test_context_manager_aborts_on_exception():
    db = Database(initial={"x": 1})
    with pytest.raises(RuntimeError):
        with db.begin() as tx:
            tx.put("x", 2)
            raise RuntimeError
    assert tx.status == "aborted"
    assert db.snapshot() == {"x": 1}


def test_runner_is_deterministic():
    steps = [
        ("a", Get("x")),
        ("b", Put("x", lambda ctx: 10)),
        ("a", ScanRange(KeyRange.prefix("x"))),
        ("b", Commit()),
        ("a", Put("y", lambda ctx: ctx["x"] + 1)),
        ("a", Commit()),
    ]
    first = run(steps, Database(initial={"x": 1}))
    second = run(steps, Database(initial={"x": 1}))
    assert first.final == second.final == {"x": 10, "y": 2}
    assert first.contexts == second.contexts


def test_keyrange_prefix():
    rng = KeyRange.prefix("doctor:")
    assert "doctor:alice" in rng
    assert "doctor;" not in rng
    assert "dog" not in rng
