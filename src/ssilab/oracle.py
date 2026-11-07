"""Brute-force serializability oracle.

Given a recorded history, decide whether some serial order of its committed
transactions reproduces every value they read and the final state. This is
the definition of (view) serializability, checked by search rather than by
any rule the engine implements, so it can catch a wrong engine.

Aborted and still-active transactions are ignored: their reads and writes
have no effect on the committed result.

The search is a depth-first walk over serial orders that replays one
transaction at a time and abandons a prefix as soon as a read does not
match. Prefixes that reach an already-failed (remaining set, state) pair are
skipped. Worst case is still factorial, so histories are limited to
``max_txns`` committed transactions (8 by default).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .history import History, Read, Scan, TxnRecord, Write

_MISSING = object()


@dataclass(frozen=True)
class Verdict:
    serializable: bool
    order: tuple[int, ...] | None  # a witnessing serial order, if one exists
    txns: int

    def __bool__(self) -> bool:
        return self.serializable


class HistoryTooLarge(ValueError):
    pass


def check(history: History, final: dict[str, Any] | None = None, max_txns: int = 8) -> Verdict:
    """Return whether ``history`` is serializable.

    ``final`` defaults to the state produced by applying the committed
    writes in commit order, which is what the engine installs.
    """
    txns = history.committed()
    if len(txns) > max_txns:
        raise HistoryTooLarge(f"{len(txns)} committed transactions; limit is {max_txns}")
    target = _freeze(history.final_state() if final is None else final)
    failed: set[tuple[frozenset[int], frozenset]] = set()
    by_id = {t.id: t for t in txns}

    def search(state: dict[str, Any], remaining: frozenset[int], order: list[int]) -> tuple[int, ...] | None:
        if not remaining:
            return tuple(order) if _freeze(state) == target else None
        memo = (remaining, _freeze(state))
        if memo in failed:
            return None
        for txn_id in sorted(remaining):
            after = _replay(by_id[txn_id], state)
            if after is None:
                continue
            order.append(txn_id)
            found = search(after, remaining - {txn_id}, order)
            if found is not None:
                return found
            order.pop()
        failed.add(memo)
        return None

    order = search(dict(history.initial), frozenset(by_id), [])
    return Verdict(order is not None, order, len(txns))


def _replay(txn: TxnRecord, state: dict[str, Any]) -> dict[str, Any] | None:
    """Run ``txn`` alone against ``state``; None if any read disagrees."""
    local = dict(state)
    for op in txn.ops:
        if isinstance(op, Read):
            if local.get(op.key, None) != op.value:
                return None
        elif isinstance(op, Write):
            local[op.key] = op.value
        elif isinstance(op, Scan):
            seen = {k: v for k, v in local.items() if k in op.rng}
            if seen != op.result:
                return None
    return local


def _freeze(state: dict[str, Any]) -> frozenset:
    return frozenset((k, _hashable(v)) for k, v in state.items())


def _hashable(value: Any) -> Any:
    try:
        hash(value)
        return value
    except TypeError:
        return repr(value)
