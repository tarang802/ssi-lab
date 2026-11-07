"""Recorded histories.

The engine appends every operation to a :class:`History`. The oracle and the
dependency-graph checker consume histories, so they never look inside the
engine: a wrong engine cannot fool them by also being wrong about itself.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, NamedTuple

from .store import KeyRange


class Read(NamedTuple):
    key: str
    value: Any
    writer: int | None  # txn that created the version read; None if the key was absent


class Write(NamedTuple):
    key: str
    value: Any


class Scan(NamedTuple):
    rng: KeyRange
    result: dict[str, Any]
    writers: dict[str, int]  # key -> txn that created each version returned


Op = Read | Write | Scan


@dataclass
class TxnRecord:
    id: int
    start_ts: int
    read_only: bool = False
    status: str = "active"  # active | committed | aborted
    commit_ts: int | None = None
    ops: list[Op] = field(default_factory=list)

    @property
    def writes(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for op in self.ops:
            if isinstance(op, Write):
                out[op.key] = op.value
        return out


@dataclass
class History:
    initial: dict[str, Any]
    txns: dict[int, TxnRecord] = field(default_factory=dict)

    def committed(self) -> list[TxnRecord]:
        """Committed transactions in commit order."""
        done = [t for t in self.txns.values() if t.status == "committed"]
        return sorted(done, key=lambda t: t.commit_ts or 0)

    def final_state(self) -> dict[str, Any]:
        """State after applying every committed transaction's writes in commit order."""
        state = dict(self.initial)
        for txn in self.committed():
            state.update(txn.writes)
        return state
