"""Transactions over the multi-version store."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Literal, NoReturn, TypeVar

from .errors import (
    ReadOnlyTransaction,
    SerializationFailure,
    TransactionAborted,
    TransactionClosed,
    WriteConflict,
)
from .history import History, Read, Scan, TxnRecord, Write
from .ssi import SsiManager
from .store import KeyRange, Store

Isolation = Literal["snapshot", "serializable"]
T = TypeVar("T")


def retry(
    db: Database,
    fn: Callable[[Transaction], T],
    max_attempts: int = 10,
    read_only: bool = False,
) -> T:
    """Run ``fn`` in a fresh transaction until it commits.

    Each attempt that ends in :class:`TransactionAborted` (a write conflict
    or a serialization failure) counts toward ``db.stats.retries``.
    """
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")
    for attempt in range(1, max_attempts + 1):
        txn = db.begin(read_only=read_only)
        try:
            result = fn(txn)
            if txn.active:
                txn.commit()
            return result
        except TransactionAborted:
            txn.abort()
            if attempt == max_attempts:
                raise
            db.stats.retries += 1
        except BaseException:
            txn.abort()
            raise
    raise AssertionError("unreachable")  # pragma: no cover


@dataclass
class Stats:
    begun: int = 0
    committed: int = 0
    aborted: int = 0
    write_conflicts: int = 0
    serialization_failures: int = 0
    retries: int = 0
    versions_pruned: int = 0


class Transaction:
    def __init__(self, db: Database, txn_id: int, start_ts: int, read_only: bool) -> None:
        self._db = db
        self.id = txn_id
        self.start_ts = start_ts
        self.read_only = read_only
        self.commit_ts: int | None = None
        self.status = "active"
        self.writes: dict[str, Any] = {}
        self.record = TxnRecord(txn_id, start_ts, read_only)
        # rw-antidependency neighbours (serializable only): readers of data
        # this transaction overwrote, and writers that overwrote data it read.
        self.in_conflicts: set[Transaction] = set()
        self.out_conflicts: set[Transaction] = set()

    def __repr__(self) -> str:
        return f"<Transaction {self.id} {self.status} start_ts={self.start_ts}>"

    @property
    def active(self) -> bool:
        return self.status == "active"

    @property
    def in_conflict(self) -> bool:
        return bool(self.in_conflicts)

    @property
    def out_conflict(self) -> bool:
        return bool(self.out_conflicts)

    def get(self, key: str) -> Any:
        """Value of ``key`` in this transaction's snapshot, or its own write."""
        self._check_active()
        if key in self.writes:
            value = self.writes[key]
            self.record.ops.append(Read(key, value, self.id))
            return value
        version = self._db.store.visible(key, self.start_ts)
        value = version.value if version else None
        if self._db._ssi is not None:
            self._db._ssi.on_read(self, key)
        self.record.ops.append(Read(key, value, version.created_by if version else None))
        return value

    def put(self, key: str, value: Any) -> None:
        """Buffer a write; it becomes visible to others only on commit."""
        self._check_active()
        if self.read_only:
            raise ReadOnlyTransaction(f"txn {self.id} is read-only")
        self.writes[key] = value
        self.record.ops.append(Write(key, value))

    def scan(self, rng: KeyRange) -> dict[str, Any]:
        """Every key in ``rng`` visible to this transaction, with its value."""
        self._check_active()
        if self._db._ssi is not None:
            self._db._ssi.on_scan(self, rng)
        result: dict[str, Any] = {}
        writers: dict[str, int] = {}
        for key in self._db.store.keys(rng):
            version = self._db.store.visible(key, self.start_ts)
            if version is not None:
                result[key] = version.value
                writers[key] = version.created_by
        for key, value in self.writes.items():
            if key in rng:
                result[key] = value
                writers[key] = self.id
        result = dict(sorted(result.items()))
        self.record.ops.append(Scan(rng, dict(result), writers))
        return result

    def commit(self) -> None:
        self._check_active()
        self._db._commit(self)

    def abort(self) -> None:
        if self.active:
            self._db._abort(self)

    def __enter__(self) -> Transaction:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if not self.active:
            return
        if exc_type is None:
            self.commit()
        else:
            self.abort()

    def _check_active(self) -> None:
        if not self.active:
            raise TransactionClosed(f"txn {self.id} is {self.status}")


class Database:
    """An in-memory MVCC database.

    ``isolation="snapshot"`` gives snapshot isolation (PostgreSQL's
    REPEATABLE READ); ``isolation="serializable"`` adds serializable
    snapshot isolation on top (PostgreSQL's SERIALIZABLE).
    """

    def __init__(
        self,
        isolation: Isolation = "snapshot",
        initial: dict[str, Any] | None = None,
        siread_cap: int | None = None,
        auto_vacuum: bool = True,
    ) -> None:
        if isolation not in ("snapshot", "serializable"):
            raise ValueError(f"unknown isolation level {isolation!r}")
        self.isolation = isolation
        self.store = Store()
        self.stats = Stats()
        self._clock = 0
        self._next_id = 1
        self.active: dict[int, Transaction] = {}
        initial = dict(initial or {})
        for key, value in initial.items():
            self.store.install(key, value, 0, 0)
        self.history = History(initial)
        self._ssi = SsiManager(self, siread_cap) if isolation == "serializable" else None
        self.auto_vacuum = auto_vacuum

    @property
    def clock(self) -> int:
        return self._clock

    def begin(self, read_only: bool = False) -> Transaction:
        txn = Transaction(self, self._next_id, self._clock, read_only)
        self._next_id += 1
        self.active[txn.id] = txn
        self.history.txns[txn.id] = txn.record
        if self._ssi is not None:
            self._ssi.on_begin(txn)
        self.stats.begun += 1
        return txn

    def snapshot(self) -> dict[str, Any]:
        """Latest committed state."""
        return self.store.snapshot(self._clock)

    def horizon(self) -> int:
        """Oldest snapshot any active transaction can still read."""
        return min((t.start_ts for t in self.active.values()), default=self._clock)

    def vacuum(self) -> int:
        """Drop versions no active or future snapshot can see; returns how many."""
        removed = self.store.prune(self.horizon())
        self.stats.versions_pruned += removed
        return removed

    def siread_records(self) -> int:
        """SIREAD records currently held (0 under snapshot isolation)."""
        return self._ssi.sireads.records() if self._ssi is not None else 0

    def run(
        self,
        fn: Callable[[Transaction], T],
        max_attempts: int = 10,
        read_only: bool = False,
    ) -> T:
        """Run ``fn`` in a transaction and commit, retrying on abort.

        ``fn`` may be called several times, so it must not have side effects
        outside the transaction. Raises the last abort error once
        ``max_attempts`` is exhausted.
        """
        return retry(self, fn, max_attempts, read_only)

    def _commit(self, txn: Transaction) -> None:
        # First committer wins: a version newer than our snapshot means a
        # concurrent transaction already committed a write to the same key.
        for key in txn.writes:
            latest = self.store.latest(key)
            if latest is not None and latest.begin_ts > txn.start_ts:
                self._abort(txn)
                self.stats.write_conflicts += 1
                raise WriteConflict(txn.id, key)
        if self._ssi is not None:
            self._ssi.before_commit(txn)
        # Every commit, read-only ones included, takes a fresh timestamp so that
        # "committed before my snapshot" and "overlapped me" stay distinguishable.
        ts = self._clock + 1
        for key, value in txn.writes.items():
            self.store.install(key, value, txn.id, ts)
        self._clock = ts
        txn.commit_ts = ts
        self._finish(txn, "committed")
        self.stats.committed += 1
        if self._ssi is not None:
            self._ssi.cleanup()

    def _abort(self, txn: Transaction) -> None:
        self._finish(txn, "aborted")
        self.stats.aborted += 1
        if self._ssi is not None:
            self._ssi.on_abort(txn)
            self._ssi.cleanup()

    def _fail(self, txn: Transaction, reason: str) -> NoReturn:
        """Abort ``txn`` for a dangerous structure and raise."""
        self._abort(txn)
        self.stats.serialization_failures += 1
        raise SerializationFailure(f"txn {txn.id}: {reason}", txn.id)

    def _finish(self, txn: Transaction, status: str) -> None:
        txn.status = status
        txn.record.status = status
        txn.record.commit_ts = txn.commit_ts
        self.active.pop(txn.id, None)
        if self.auto_vacuum:
            self.vacuum()
