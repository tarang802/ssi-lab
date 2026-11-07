import random

import pytest
from hypothesis import given, settings

from ssilab import Commit, Database, Get, KeyRange, Put, ScanRange, oracle, run
from ssilab.history import History, Read, TxnRecord, Write
from ssilab.schedules import DEFAULT_INITIAL, generate

from .strategies import schedules
from .test_write_conflicts import DOCTORS


def _txn(txn_id, commit_ts, *ops):
    return TxnRecord(txn_id, 0, status="committed", commit_ts=commit_ts, ops=list(ops))


def test_serial_history_is_serializable():
    h = History({"x": 0})
    h.txns[1] = _txn(1, 1, Read("x", 0, 0), Write("x", 1))
    h.txns[2] = _txn(2, 2, Read("x", 1, 1), Write("x", 2))
    verdict = oracle.check(h)
    assert verdict.serializable
    assert verdict.order == (1, 2)


def test_lost_update_history_is_not_serializable():
    h = History({"x": 0})
    h.txns[1] = _txn(1, 1, Read("x", 0, 0), Write("x", 1))
    h.txns[2] = _txn(2, 2, Read("x", 0, 0), Write("x", 2))
    assert not oracle.check(h)


def test_witness_order_may_differ_from_commit_order():
    # t2 commits first but read the initial value t1 overwrote: order t2, t1.
    h = History({"x": 0, "y": 0})
    h.txns[1] = _txn(1, 2, Write("x", 1))
    h.txns[2] = _txn(2, 1, Read("x", 0, 0), Write("y", 1))
    assert oracle.check(h).order == (2, 1)


def test_aborted_transactions_are_ignored():
    h = History({"x": 0})
    h.txns[1] = _txn(1, 1, Read("x", 0, 0), Write("x", 1))
    h.txns[2] = TxnRecord(2, 0, status="aborted", ops=[Read("x", 0, 0), Write("x", 9)])
    assert oracle.check(h)


def test_history_size_limit():
    h = History({})
    for i in range(1, 10):
        h.txns[i] = _txn(i, i)
    with pytest.raises(oracle.HistoryTooLarge):
        oracle.check(h)


def test_oracle_flags_write_skew_at_snapshot_isolation():
    db = Database("snapshot", {"oncall:alice": 1, "oncall:bob": 1})
    run(DOCTORS, db)
    assert not oracle.check(db.history)


def test_oracle_flags_phantom_write_skew():
    room = KeyRange.prefix("booking:")
    free = lambda c: not c[room]  # noqa: E731
    db = Database("snapshot", {})
    run(
        [
            ("t1", ScanRange(room)),
            ("t2", ScanRange(room)),
            ("t1", Put("booking:t1", 1, when=free)),
            ("t2", Put("booking:t2", 1, when=free)),
            ("t1", Commit()),
            ("t2", Commit()),
        ],
        db,
    )
    assert not oracle.check(db.history)


def test_snapshot_isolation_produces_non_serializable_histories():
    rng = random.Random(7)
    violations = 0
    for _ in range(500):
        db = Database("snapshot", DEFAULT_INITIAL)
        run(generate(rng, n_txns=3, max_ops=4), db)
        violations += not oracle.check(db.history)
    assert violations > 0


@settings(max_examples=300, deadline=None)
@given(schedules())
def test_snapshot_histories_are_reproducible(steps):
    first = Database("snapshot", DEFAULT_INITIAL)
    second = Database("snapshot", DEFAULT_INITIAL)
    a, b = run(steps, first), run(steps, second)
    assert (a.committed, a.final) == (b.committed, b.final)
    assert oracle.check(first.history).serializable == oracle.check(second.history).serializable


def test_reads_of_missing_keys_must_match():
    h = History({})
    h.txns[1] = _txn(1, 1, Write("k", 1))
    h.txns[2] = _txn(2, 2, Read("k", None, None))
    assert oracle.check(h).order == (2, 1)
    db = Database()
    run([("a", Get("k")), ("a", Commit())], db)
    assert oracle.check(db.history)
