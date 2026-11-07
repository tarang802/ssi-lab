"""Random transaction schedules.

A schedule is a list of runner steps: each transaction's operations in
program order, interleaved with the others. Written values are unique per
(transaction, operation), so the oracle can always tell which write a read
observed.

``generate`` uses :mod:`random` and is what the benchmarks call; the tests
drive the same builder from Hypothesis (see ``tests/strategies.py``).
"""

from __future__ import annotations

import random
from dataclasses import dataclass

from .runner import Begin, Commit, Get, Op, Put, ScanRange, Step
from .store import KeyRange

DEFAULT_KEYS = ("a", "b", "c", "d")
DEFAULT_INITIAL = {"a": 0, "b": 0, "c": 0}  # "d" starts absent, so writes to it are inserts
DEFAULT_RANGES = (KeyRange("a", "c"), KeyRange("b", "e"), KeyRange("c"))


@dataclass(frozen=True)
class OpSpec:
    kind: str  # "get" | "put" | "scan"
    arg: int  # index into keys or ranges


def build(txn_programs: list[list[OpSpec]], interleaving: list[int],
          keys=DEFAULT_KEYS, ranges=DEFAULT_RANGES) -> list[Step]:
    """Turn per-transaction programs and an interleaving into steps.

    ``interleaving`` lists transaction indexes; the n-th occurrence of index i
    runs transaction i's n-th step (its Begin, then its ops, then Commit).
    Indexes beyond a transaction's last step are ignored, and any steps not
    reached are appended in transaction order.
    """
    queues: list[list[Op]] = []
    for i, program in enumerate(txn_programs):
        ops: list[Op] = [Begin()]
        for j, spec in enumerate(program):
            if spec.kind == "get":
                ops.append(Get(keys[spec.arg % len(keys)]))
            elif spec.kind == "put":
                ops.append(Put(keys[spec.arg % len(keys)], (i + 1) * 100 + j))
            else:
                ops.append(ScanRange(ranges[spec.arg % len(ranges)]))
        ops.append(Commit())
        queues.append(ops)
    steps: list[Step] = []
    cursor = [0] * len(queues)
    for i in interleaving:
        if 0 <= i < len(queues) and cursor[i] < len(queues[i]):
            steps.append((f"t{i}", queues[i][cursor[i]]))
            cursor[i] += 1
    for i, queue in enumerate(queues):
        steps.extend((f"t{i}", op) for op in queue[cursor[i]:])
    return steps


def generate(rng: random.Random, n_txns: int = 3, max_ops: int = 4,
             keys=DEFAULT_KEYS, ranges=DEFAULT_RANGES, scan_weight: float = 0.15) -> list[Step]:
    programs = []
    for _ in range(n_txns):
        program = []
        for _ in range(rng.randint(1, max_ops)):
            roll = rng.random()
            if roll < scan_weight:
                program.append(OpSpec("scan", rng.randrange(len(ranges))))
            elif roll < scan_weight + (1 - scan_weight) / 2:
                program.append(OpSpec("get", rng.randrange(len(keys))))
            else:
                program.append(OpSpec("put", rng.randrange(len(keys))))
        programs.append(program)
    tokens = [i for i, p in enumerate(programs) for _ in range(len(p) + 2)]
    rng.shuffle(tokens)
    return build(programs, tokens, keys, ranges)
