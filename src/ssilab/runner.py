"""Deterministic scenario runner.

A scenario is an explicit interleaving: a list of ``(txn_name, op)`` steps
executed one at a time on a single thread. The same steps always produce the
same history, so every anomaly is reproducible.

Writes may depend on what the transaction has read. ``Put.value`` may be a
callable taking the transaction's context (a dict of key -> value for gets,
and ``KeyRange`` -> result dict for scans), and ``Put.when`` may skip the
write entirely. The PostgreSQL harness evaluates them the same way.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Callable

from .errors import TransactionAborted
from .store import KeyRange

if TYPE_CHECKING:
    from .engine import Database, Transaction

Context = dict[Any, Any]


@dataclass(frozen=True)
class Begin:
    read_only: bool = False


@dataclass(frozen=True)
class Get:
    key: str


@dataclass(frozen=True)
class Put:
    key: str
    value: Any | Callable[[Context], Any]
    when: Callable[[Context], bool] | None = None

    def resolve(self, ctx: Context) -> tuple[bool, Any]:
        if self.when is not None and not self.when(ctx):
            return False, None
        value = self.value(ctx) if callable(self.value) else self.value
        return True, value


@dataclass(frozen=True)
class ScanRange:
    rng: KeyRange


@dataclass(frozen=True)
class Commit:
    pass


@dataclass(frozen=True)
class Abort:
    pass


Op = Begin | Get | Put | ScanRange | Commit | Abort
Step = tuple[str, Op]


@dataclass
class Outcome:
    committed: set[str] = field(default_factory=set)
    aborted: set[str] = field(default_factory=set)
    errors: dict[str, str] = field(default_factory=dict)
    final: dict[str, Any] = field(default_factory=dict)
    contexts: dict[str, Context] = field(default_factory=dict)
    txn_ids: dict[str, int] = field(default_factory=dict)


def run(steps: list[Step], db: Database) -> Outcome:
    """Execute ``steps`` against ``db`` in order.

    A transaction begins implicitly at its first step unless that step is an
    explicit ``Begin``. Once the engine aborts a transaction, its remaining
    steps are skipped. Transactions with no ``Commit`` step are left active.
    """
    out = Outcome()
    txns: dict[str, Transaction] = {}
    for name, op in steps:
        if name in out.aborted or name in out.committed:
            continue
        ctx = out.contexts.setdefault(name, {})
        txn = txns.get(name)
        if txn is None:
            txn = db.begin(read_only=op.read_only if isinstance(op, Begin) else False)
            txns[name] = txn
            out.txn_ids[name] = txn.id
            if isinstance(op, Begin):
                continue
        try:
            _apply(txn, op, ctx)
        except TransactionAborted as exc:
            txn.abort()
            out.aborted.add(name)
            out.errors[name] = type(exc).__name__
            continue
        if isinstance(op, Commit):
            out.committed.add(name)
        elif isinstance(op, Abort):
            out.aborted.add(name)
            out.errors[name] = "user abort"
    out.final = db.snapshot()
    return out


def _apply(txn: Transaction, op: Op, ctx: Context) -> None:
    if isinstance(op, Begin):
        return
    if isinstance(op, Get):
        ctx[op.key] = txn.get(op.key)
    elif isinstance(op, Put):
        do, value = op.resolve(ctx)
        if do:
            txn.put(op.key, value)
    elif isinstance(op, ScanRange):
        ctx[op.rng] = txn.scan(op.rng)
    elif isinstance(op, Commit):
        txn.commit()
    elif isinstance(op, Abort):
        txn.abort()
    else:  # pragma: no cover
        raise TypeError(f"unknown op {op!r}")
