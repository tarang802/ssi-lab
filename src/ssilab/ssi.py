"""Serializable snapshot isolation.

Implements the rule written down in docs/adr/0001-ssi-rule.md:

* Every read registers a SIREAD record (a key, or a key range for scans).
* An rw-antidependency ``R -> W`` is recorded between concurrent
  transactions when R read a version of a key and W wrote a newer one. It is
  found from either side: when R reads and sees that a newer version was
  committed after its snapshot, or when W commits a key that R holds a SIREAD
  record on.
* A dangerous structure is ``I -> P -> O`` (``I`` may equal ``O``) where
  ``O`` committed before both ``P`` and ``I``. If ``I`` is read-only, ``O``
  must also have committed before ``I`` took its snapshot.
* When a structure becomes dangerous, an active transaction in it is
  aborted with SerializationFailure: the pivot when it tries to commit, or
  the reader whose read created the last edge.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from .store import KeyRange

if TYPE_CHECKING:
    from .engine import Database, Transaction


RELATION = "*"


def group_of(key: str) -> str:
    """Coarse lock granule for ``key``: the part before the first ``:``."""
    return key.split(":", 1)[0] if ":" in key else ""


class SireadTable:
    """Which transactions read which keys or key ranges.

    With a ``cap``, a transaction holding more than ``cap`` records has its
    key records coarsened into one record per key group (the prefix before
    the first ``:``). If that is still over the cap, everything collapses
    into a single relation-wide record. Coarse records cover more keys than
    were read, so they cost memory less and abort more: that trade-off is
    what the cap experiment measures. PostgreSQL does the same with
    tuple -> page -> relation predicate locks.
    """

    def __init__(self, cap: int | None = None) -> None:
        if cap is not None and cap < 1:
            raise ValueError("siread_cap must be at least 1")
        self.cap = cap
        self.by_key: dict[str, set[int]] = {}
        self.keys_of: dict[int, set[str]] = {}
        self.by_group: dict[str, set[int]] = {}
        self.groups_of: dict[int, set[str]] = {}
        self.ranges_of: dict[int, set[KeyRange]] = {}
        self.relation: set[int] = set()
        self.peak = 0
        self.coarsenings = 0

    def add_key(self, txn_id: int, key: str) -> None:
        if txn_id in self.relation or group_of(key) in self.groups_of.get(txn_id, ()):
            return
        self.by_key.setdefault(key, set()).add(txn_id)
        self.keys_of.setdefault(txn_id, set()).add(key)
        self._enforce_cap(txn_id)

    def add_range(self, txn_id: int, rng: KeyRange) -> None:
        if txn_id in self.relation:
            return
        self.ranges_of.setdefault(txn_id, set()).add(rng)
        self._enforce_cap(txn_id)

    def readers(self, key: str) -> set[int]:
        found = set(self.by_key.get(key, ()))
        found |= self.by_group.get(group_of(key), set())
        found |= self.relation
        for txn_id, ranges in self.ranges_of.items():
            if any(key in rng for rng in ranges):
                found.add(txn_id)
        return found

    def release(self, txn_id: int) -> None:
        self._drop_keys(txn_id)
        for group in self.groups_of.pop(txn_id, ()):
            holders = self.by_group.get(group)
            if holders is not None:
                holders.discard(txn_id)
                if not holders:
                    del self.by_group[group]
        self.ranges_of.pop(txn_id, None)
        self.relation.discard(txn_id)

    def records(self, txn_id: int | None = None) -> int:
        if txn_id is not None:
            return (
                len(self.keys_of.get(txn_id, ()))
                + len(self.groups_of.get(txn_id, ()))
                + len(self.ranges_of.get(txn_id, ()))
                + (txn_id in self.relation)
            )
        return (
            sum(len(k) for k in self.keys_of.values())
            + sum(len(g) for g in self.groups_of.values())
            + sum(len(r) for r in self.ranges_of.values())
            + len(self.relation)
        )

    def _enforce_cap(self, txn_id: int) -> None:
        if self.cap is not None and self.records(txn_id) > self.cap:
            self.coarsenings += 1
            for key in list(self.keys_of.get(txn_id, ())):
                group = group_of(key)
                self.by_group.setdefault(group, set()).add(txn_id)
                self.groups_of.setdefault(txn_id, set()).add(group)
            self._drop_keys(txn_id)
            if self.records(txn_id) > self.cap:
                self.release(txn_id)
                self.relation.add(txn_id)
        self.peak = max(self.peak, self.records())

    def _drop_keys(self, txn_id: int) -> None:
        for key in self.keys_of.pop(txn_id, ()):
            holders = self.by_key.get(key)
            if holders is not None:
                holders.discard(txn_id)
                if not holders:
                    del self.by_key[key]


def concurrent(a: Transaction, b: Transaction) -> bool:
    """True if neither transaction committed before the other's snapshot."""
    a_end = a.commit_ts if a.commit_ts is not None else float("inf")
    b_end = b.commit_ts if b.commit_ts is not None else float("inf")
    return a.start_ts < b_end and b.start_ts < a_end


def _committed_before(o: Transaction, t: Transaction) -> bool:
    if t.status != "committed":
        return True
    return o.commit_ts < t.commit_ts  # type: ignore[operator]


def _known_read_only(t: Transaction) -> bool:
    return t.read_only or (t.status == "committed" and not t.writes)


def dangerous(i: Transaction, p: Transaction, o: Transaction) -> bool:
    """Is ``i -> p -> o`` a dangerous structure right now?"""
    if o.status != "committed":
        return False
    if not _committed_before(o, p):
        return False
    if i is not o:
        if i.status == "committed" and i.commit_ts < o.commit_ts:  # type: ignore[operator]
            return False
        if _known_read_only(i) and o.commit_ts > i.start_ts:  # type: ignore[operator]
            return False
    return True


class SsiManager:
    def __init__(self, db: Database, siread_cap: int | None = None) -> None:
        self.db = db
        self.sireads = SireadTable(siread_cap)
        # Active transactions plus committed ones that still overlap an active one.
        self.tracked: dict[int, Transaction] = {}

    def on_begin(self, txn: Transaction) -> None:
        self.tracked[txn.id] = txn

    def on_read(self, txn: Transaction, key: str) -> None:
        self.sireads.add_key(txn.id, key)
        for version in self.db.store.newer_than(key, txn.start_ts):
            self._read_edge(txn, version.created_by)

    def on_scan(self, txn: Transaction, rng: KeyRange) -> None:
        self.sireads.add_range(txn.id, rng)
        for key in self.db.store.keys(rng):
            for version in self.db.store.newer_than(key, txn.start_ts):
                self._read_edge(txn, version.created_by)

    def _read_edge(self, reader: Transaction, writer_id: int) -> None:
        writer = self.tracked.get(writer_id)
        if writer is None or writer is reader or not concurrent(reader, writer):
            return
        self._add_edge(reader, writer)
        # The writer already committed; if it is a pivot whose own out-edge
        # committed first, only the reader can still be aborted.
        for out in writer.out_conflicts:
            if dangerous(reader, writer, out):
                self.db._fail(reader, f"rw edge to committed pivot txn {writer.id}")
        for inc in reader.in_conflicts:
            if dangerous(inc, reader, writer):
                self.db._fail(reader, f"pivot between txn {inc.id} and committed txn {writer.id}")

    def before_commit(self, txn: Transaction) -> None:
        for key in txn.writes:
            for reader_id in self.sireads.readers(key):
                reader = self.tracked.get(reader_id)
                if reader is not None and reader is not txn and concurrent(reader, txn):
                    self._add_edge(reader, txn)
        for inc in txn.in_conflicts:
            for out in txn.out_conflicts:
                if dangerous(inc, txn, out):
                    self.db._fail(txn, f"pivot between txn {inc.id} and committed txn {out.id}")

    def on_abort(self, txn: Transaction) -> None:
        self._forget(txn)

    def cleanup(self) -> None:
        """Forget committed transactions that no active transaction overlaps."""
        active = self.db.active
        horizon = min((t.start_ts for t in active.values()), default=self.db.clock)
        for txn in list(self.tracked.values()):
            if txn.status == "committed" and txn.commit_ts <= horizon:  # type: ignore[operator]
                self._forget(txn)

    def _add_edge(self, reader: Transaction, writer: Transaction) -> None:
        reader.out_conflicts.add(writer)
        writer.in_conflicts.add(reader)

    def _forget(self, txn: Transaction) -> None:
        self.sireads.release(txn.id)
        for other in txn.in_conflicts:
            other.out_conflicts.discard(txn)
        for other in txn.out_conflicts:
            other.in_conflicts.discard(txn)
        txn.in_conflicts.clear()
        txn.out_conflicts.clear()
        self.tracked.pop(txn.id, None)
