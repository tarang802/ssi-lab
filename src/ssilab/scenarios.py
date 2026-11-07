"""The scenario library.

Each scenario is an initial state, an explicit interleaving, and the outcome
expected at each isolation level. The engine and PostgreSQL run the same
steps; ``tests/test_scenarios.py`` checks the engine, ``tests/test_postgres.py``
checks PostgreSQL, and ``python -m ssilab.compare`` prints the side-by-side
table in the README.

Levels are named after the engine; PostgreSQL runs ``snapshot`` as
REPEATABLE READ and ``serializable`` as SERIALIZABLE.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .runner import Begin, Commit, Get, Put, ScanRange, Step
from .store import KeyRange

LEVELS = ("snapshot", "serializable")


@dataclass(frozen=True)
class Expected:
    committed: frozenset[str]
    aborted: frozenset[str]
    final: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def of(cls, committed: str, aborted: str = "", **final: Any) -> Expected:
        return cls(frozenset(committed.split()), frozenset(aborted.split()), final)

    def matches(self, committed: set[str], aborted: set[str], final: dict[str, Any]) -> bool:
        return committed == self.committed and aborted == self.aborted and final == self.final


@dataclass(frozen=True)
class Scenario:
    name: str
    summary: str
    initial: dict[str, Any]
    steps: list[Step]
    expected: dict[str, Expected]


def _both_on_call(ctx) -> bool:
    return ctx["oncall:alice"] + ctx["oncall:bob"] >= 2


DOCTORS_ON_CALL = Scenario(
    "doctors_on_call",
    "Write skew: each doctor goes off call if the other is still on call.",
    {"oncall:alice": 1, "oncall:bob": 1},
    [
        ("alice", Get("oncall:alice")),
        ("alice", Get("oncall:bob")),
        ("bob", Get("oncall:alice")),
        ("bob", Get("oncall:bob")),
        ("alice", Put("oncall:alice", 0, when=_both_on_call)),
        ("bob", Put("oncall:bob", 0, when=_both_on_call)),
        ("alice", Commit()),
        ("bob", Commit()),
    ],
    {
        "snapshot": Expected.of("alice bob", **{"oncall:alice": 0, "oncall:bob": 0}),
        "serializable": Expected.of("alice", "bob", **{"oncall:alice": 0, "oncall:bob": 1}),
    },
)

LOST_UPDATE = Scenario(
    "lost_update",
    "Two deposits read the same balance; the second writer commits after the first.",
    {"balance": 100},
    [
        ("t1", Get("balance")),
        ("t2", Get("balance")),
        ("t1", Put("balance", lambda c: c["balance"] + 10)),
        ("t1", Commit()),
        ("t2", Put("balance", lambda c: c["balance"] + 20)),
        ("t2", Commit()),
    ],
    {
        "snapshot": Expected.of("t1", "t2", balance=110),
        "serializable": Expected.of("t1", "t2", balance=110),
    },
)


def _withdraw(ctx) -> int:
    fee = 1 if ctx["x"] + ctx["y"] < 10 else 0
    return ctx["x"] - 10 - fee


READ_ONLY_ANOMALY = Scenario(
    "read_only_anomaly",
    "Fekete et al. 2004: a read-only report sees a deposit but not the withdrawal "
    "that was charged a fee because it did not see the deposit.",
    {"x": 0, "y": 0},
    [
        ("withdraw", Get("x")),
        ("withdraw", Get("y")),
        ("deposit", Get("y")),
        ("deposit", Put("y", lambda c: c["y"] + 20)),
        ("deposit", Commit()),
        ("report", Begin(read_only=True)),
        ("report", Get("x")),
        ("report", Get("y")),
        ("report", Commit()),
        ("withdraw", Put("x", _withdraw)),
        ("withdraw", Commit()),
    ],
    {
        "snapshot": Expected.of("withdraw deposit report", x=-11, y=20),
        "serializable": Expected.of("deposit report", "withdraw", x=0, y=20),
    },
)

ROOM = KeyRange.prefix("booking:room1:")


def _room_free(ctx) -> bool:
    return not ctx[ROOM]


PHANTOM = Scenario(
    "phantom",
    "Two transactions check that a room has no bookings, then each inserts one.",
    {"booking:room2:carol": 1},
    [
        ("t1", ScanRange(ROOM)),
        ("t2", ScanRange(ROOM)),
        ("t1", Put("booking:room1:t1", 1, when=_room_free)),
        ("t2", Put("booking:room1:t2", 1, when=_room_free)),
        ("t1", Commit()),
        ("t2", Commit()),
    ],
    {
        "snapshot": Expected.of(
            "t1 t2", **{"booking:room1:t1": 1, "booking:room1:t2": 1, "booking:room2:carol": 1}
        ),
        "serializable": Expected.of("t1", "t2", **{"booking:room1:t1": 1, "booking:room2:carol": 1}),
    },
)

LONG_READER = Scenario(
    "long_reader",
    "A reader holds its snapshot while three writers update the key it read.",
    {"x": 0, "y": 0},
    [
        ("reader", Get("x")),
        ("w1", Put("x", 1)),
        ("w1", Commit()),
        ("w2", Put("x", 2)),
        ("w2", Commit()),
        ("w3", Put("x", 3)),
        ("w3", Commit()),
        ("reader", Get("y")),
        ("reader", Put("seen", lambda c: c["x"])),
        ("reader", Commit()),
    ],
    {
        "snapshot": Expected.of("reader w1 w2 w3", x=3, y=0, seen=0),
        "serializable": Expected.of("reader w1 w2 w3", x=3, y=0, seen=0),
    },
)


def _increment(ctx) -> int:
    return ctx["counter"] + 1


HOT_COUNTER = Scenario(
    "hot_counter",
    "Three transactions increment one counter at the same time.",
    {"counter": 0},
    [
        ("t1", Get("counter")),
        ("t2", Get("counter")),
        ("t3", Get("counter")),
        ("t1", Put("counter", _increment)),
        ("t2", Put("counter", _increment)),
        ("t3", Put("counter", _increment)),
        ("t1", Commit()),
        ("t2", Commit()),
        ("t3", Commit()),
    ],
    {
        "snapshot": Expected.of("t1", "t2 t3", counter=1),
        "serializable": Expected.of("t1", "t2 t3", counter=1),
    },
)

ALL = [DOCTORS_ON_CALL, LOST_UPDATE, READ_ONLY_ANOMALY, PHANTOM, LONG_READER, HOT_COUNTER]
BY_NAME = {s.name: s for s in ALL}
