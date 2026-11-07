"""Run scenarios against a real PostgreSQL server.

PostgreSQL is the reference, not part of the engine. Each named
transaction gets its own connection, and the steps run in the scenario's
order. Data lives in a single table ``kv(key text primary key, value bigint)``.

One difference from the engine needs handling: PostgreSQL takes row locks
when it writes, so a statement can block until another transaction commits
or aborts. A single thread stepping through the scenario would then hang.
So each connection runs its statements on its own worker thread, and the
driver waits at most ``block_timeout`` seconds for a step. If the step is
still running, the connection is marked blocked and the driver moves on to
the next step. Before a blocked connection's next step is sent, its pending
statement is awaited. Usually it is released by a later commit or rollback,
often with a serialization failure.

Requires ``psycopg`` (``pip install ssilab[postgres]``).
"""

from __future__ import annotations

import os
from concurrent.futures import Future, ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout
from contextlib import ExitStack
from typing import Any

import psycopg
from psycopg import errors

from .runner import Abort, Begin, Commit, Context, Get, Op, Outcome, Put, ScanRange, Step
from .scenarios import Scenario

DEFAULT_DSN = "postgresql://postgres:postgres@localhost:55440/ssilab"
LEVEL_SQL = {"snapshot": "REPEATABLE READ", "serializable": "SERIALIZABLE"}
_ABORT_ERRORS = (errors.SerializationFailure, errors.DeadlockDetected)


def dsn_from_env() -> str | None:
    return os.environ.get("SSILAB_PG_DSN")


class _Session:
    """One transaction on its own connection and worker thread."""

    def __init__(self, dsn: str, level: str, connect_timeout: int) -> None:
        self.conn = psycopg.connect(dsn, autocommit=True, connect_timeout=connect_timeout)
        self.level = LEVEL_SQL[level]
        self.pool = ThreadPoolExecutor(max_workers=1)
        self.pending: Future | None = None
        self.started = False
        self.ctx: Context = {}

    def close(self) -> None:
        self.pool.shutdown(wait=True)
        self.conn.close()

    def submit(self, op: Op) -> Future:
        self.pending = self.pool.submit(self._execute, op)
        return self.pending

    def _execute(self, op: Op) -> str:
        cur = self.conn.cursor()
        if not self.started:
            ro = " READ ONLY" if isinstance(op, Begin) and op.read_only else ""
            cur.execute(f"BEGIN ISOLATION LEVEL {self.level}{ro}")
            cur.execute("SELECT 1")  # take the snapshot now, as the engine does at begin
            self.started = True
        if isinstance(op, Begin):
            pass
        elif isinstance(op, Get):
            row = cur.execute("SELECT value FROM kv WHERE key = %s", (op.key,)).fetchone()
            self.ctx[op.key] = row[0] if row else None
        elif isinstance(op, Put):
            do, value = op.resolve(self.ctx)
            if do:
                cur.execute(
                    "INSERT INTO kv (key, value) VALUES (%s, %s) "
                    "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                    (op.key, value),
                )
        elif isinstance(op, ScanRange):
            if op.rng.hi is None:
                rows = cur.execute(
                    "SELECT key, value FROM kv WHERE key >= %s ORDER BY key", (op.rng.lo,)
                ).fetchall()
            else:
                rows = cur.execute(
                    "SELECT key, value FROM kv WHERE key >= %s AND key < %s ORDER BY key",
                    (op.rng.lo, op.rng.hi),
                ).fetchall()
            self.ctx[op.rng] = dict(rows)
        elif isinstance(op, Commit):
            cur.execute("COMMIT")
            return "committed"
        elif isinstance(op, Abort):
            cur.execute("ROLLBACK")
            return "aborted"
        return "ok"

    def rollback_quietly(self) -> None:
        try:
            self.conn.execute("ROLLBACK")
        except psycopg.Error:
            pass


def reset(dsn: str, initial: dict[str, Any]) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS kv")
        conn.execute("CREATE TABLE kv (key text PRIMARY KEY, value bigint)")
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO kv VALUES (%s, %s)", list(initial.items()))


def read_all(dsn: str) -> dict[str, Any]:
    with psycopg.connect(dsn, autocommit=True) as conn:
        return dict(conn.execute("SELECT key, value FROM kv ORDER BY key").fetchall())


def run_steps(
    steps: list[Step],
    level: str,
    dsn: str = DEFAULT_DSN,
    block_timeout: float = 0.25,
    lock_wait: float = 10.0,
) -> Outcome:
    """Execute ``steps`` against PostgreSQL at ``level`` and report the outcome."""
    out = Outcome()
    sessions: dict[str, _Session] = {}

    def settle(name: str, future: Future, timeout: float) -> None:
        session = sessions[name]
        try:
            result = future.result(timeout=timeout)
        except FutureTimeout:
            raise
        except _ABORT_ERRORS as exc:
            session.rollback_quietly()
            out.aborted.add(name)
            out.errors[name] = f"{type(exc).__name__} ({exc.sqlstate})"
        else:
            if result == "committed":
                out.committed.add(name)
            elif result == "aborted":
                out.aborted.add(name)
                out.errors[name] = "user abort"
        finally:
            if future.done():
                session.pending = None

    with ExitStack() as stack:
        for name, op in steps:
            if name in out.committed or name in out.aborted:
                continue
            if name not in sessions:
                sessions[name] = _Session(dsn, level, connect_timeout=5)
                stack.callback(sessions[name].close)
            session = sessions[name]
            if session.pending is not None:  # still blocked from an earlier step
                settle(name, session.pending, lock_wait)
                if name in out.aborted:
                    continue
            future = session.submit(op)
            try:
                settle(name, future, block_timeout)
            except FutureTimeout:
                pass  # blocked on a lock; leave it pending
            # A step may have released other connections' locks.
            for other, s in sessions.items():
                if other != name and s.pending is not None and s.pending.done():
                    settle(other, s.pending, 0)
        for name, session in sessions.items():
            if session.pending is not None:
                settle(name, session.pending, lock_wait)
            out.contexts[name] = session.ctx
            if name not in out.committed and name not in out.aborted:
                session.rollback_quietly()
    out.final = read_all(dsn)
    return out


def run_scenario(scenario: Scenario, level: str, dsn: str = DEFAULT_DSN, **kwargs: Any) -> Outcome:
    reset(dsn, scenario.initial)
    return run_steps(scenario.steps, level, dsn, **kwargs)
