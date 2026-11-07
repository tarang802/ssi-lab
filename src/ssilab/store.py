"""Multi-version key-value store.

Each key maps to a version chain ordered oldest to newest. A version is
created when the transaction that wrote it commits, so every version in a
chain is committed: uncommitted writes live in the transaction's write buffer
and never reach the store.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterator


@dataclass
class Version:
    value: Any
    created_by: int
    begin_ts: int
    end_ts: int | None = None  # commit ts of the version that replaced this one


@dataclass(frozen=True)
class KeyRange:
    """Half-open key range ``[lo, hi)``; ``hi=None`` means unbounded."""

    lo: str
    hi: str | None = None

    @classmethod
    def prefix(cls, prefix: str) -> KeyRange:
        if not prefix:
            return cls("")
        return cls(prefix, prefix[:-1] + chr(ord(prefix[-1]) + 1))

    def __contains__(self, key: object) -> bool:
        if not isinstance(key, str):
            return False
        return key >= self.lo and (self.hi is None or key < self.hi)

    def __str__(self) -> str:
        return f"[{self.lo!r}, {self.hi!r})"


class Store:
    def __init__(self) -> None:
        self._chains: dict[str, list[Version]] = {}

    def install(self, key: str, value: Any, txn_id: int, ts: int) -> None:
        chain = self._chains.setdefault(key, [])
        if chain:
            chain[-1].end_ts = ts
        chain.append(Version(value, txn_id, ts))

    def visible(self, key: str, ts: int) -> Version | None:
        """Newest version committed at or before ``ts``."""
        for version in reversed(self._chains.get(key, ())):
            if version.begin_ts <= ts:
                return version
        return None

    def latest(self, key: str) -> Version | None:
        chain = self._chains.get(key)
        return chain[-1] if chain else None

    def newer_than(self, key: str, ts: int) -> list[Version]:
        """Versions of ``key`` committed after ``ts``, oldest first."""
        return [v for v in self._chains.get(key, ()) if v.begin_ts > ts]

    def keys(self, rng: KeyRange | None = None) -> Iterator[str]:
        for key in sorted(self._chains):
            if rng is None or key in rng:
                yield key

    def chain(self, key: str) -> list[Version]:
        return list(self._chains.get(key, ()))

    def snapshot(self, ts: int) -> dict[str, Any]:
        out = {}
        for key in sorted(self._chains):
            version = self.visible(key, ts)
            if version is not None:
                out[key] = version.value
        return out

    def version_count(self) -> int:
        return sum(len(chain) for chain in self._chains.values())

    def prune(self, horizon: int) -> int:
        """Drop versions no snapshot at or after ``horizon`` can see.

        For each key the newest version with ``begin_ts <= horizon`` is kept,
        along with everything newer. Returns the number of versions removed.
        """
        removed = 0
        for chain in self._chains.values():
            keep_from = 0
            for i, version in enumerate(chain):
                if version.begin_ts <= horizon:
                    keep_from = i
                else:
                    break
            if keep_from:
                del chain[:keep_from]
                removed += keep_from
        return removed
