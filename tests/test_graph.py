import random

from hypothesis import given, settings

from ssilab import Database, graph, oracle, run
from ssilab.history import History, Read, TxnRecord, Write
from ssilab.scenarios import DOCTORS_ON_CALL, PHANTOM
from ssilab.schedules import DEFAULT_INITIAL, generate

from .strategies import schedules


def _txn(txn_id, commit_ts, *ops):
    return TxnRecord(txn_id, 0, status="committed", commit_ts=commit_ts, ops=list(ops))


def test_edges_of_a_serial_history():
    h = History({"x": 0})
    h.txns[1] = _txn(1, 1, Read("x", 0, 0), Write("x", 1))
    h.txns[2] = _txn(2, 2, Read("x", 1, 1), Write("x", 2))
    g = graph.build(h)
    assert g.edges == {(1, 2): {"ww", "wr"}}
    assert g.acyclic


def test_write_skew_is_a_cycle_of_rw_edges():
    db = Database("snapshot", DOCTORS_ON_CALL.initial)
    run(DOCTORS_ON_CALL.steps, db)
    g = graph.build(db.history)
    assert sorted(g.find_cycle()) == [1, 2]
    assert all(kinds == {"rw"} for kinds in g.edges.values())


def test_phantom_creates_rw_edges_through_the_scan():
    db = Database("snapshot", PHANTOM.initial)
    run(PHANTOM.steps, db)
    assert not graph.is_conflict_serializable(db.history)


def test_blind_writes_are_view_but_not_conflict_serializable():
    # Classic example: t1 r(x) ... t2 w(x) t1 w(x) t3 w(x).
    h = History({"x": 0})
    h.txns[1] = _txn(1, 2, Read("x", 0, 0), Write("x", 1))
    h.txns[2] = _txn(2, 1, Write("x", 2))
    h.txns[3] = _txn(3, 3, Write("x", 3))
    assert oracle.check(h)
    assert not graph.is_conflict_serializable(h)


@settings(max_examples=500, deadline=None)
@given(schedules(min_txns=2, max_txns=4))
def test_acyclic_graph_implies_oracle_accepts(steps):
    db = Database("snapshot", DEFAULT_INITIAL)
    run(steps, db)
    if graph.is_conflict_serializable(db.history):
        assert oracle.check(db.history)


@settings(max_examples=500, deadline=None)
@given(schedules(min_txns=2, max_txns=5))
def test_ssi_histories_have_acyclic_graphs(steps):
    db = Database("serializable", DEFAULT_INITIAL)
    run(steps, db)
    assert graph.is_conflict_serializable(db.history)


def test_graph_scales_past_the_oracle_limit():
    rng = random.Random(3)
    db = Database("serializable", DEFAULT_INITIAL)
    run(generate(rng, n_txns=30, max_ops=4), db)
    assert graph.is_conflict_serializable(db.history)
