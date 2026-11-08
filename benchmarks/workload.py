"""Shared workload for the benchmarks.

Each transaction reads two keys and increments the first one, which gives
both write-write conflicts (same first key) and rw-antidependencies (one
transaction's second key is another's first). With probability ``hot``, a
key is drawn from a two-key hot set instead of uniformly.

The engine is driven by a seeded scheduler: ``clients`` transactions are in
flight at once, and each step advances one randomly chosen client by one
operation. An aborted transaction is retried with the same keys. This
measures the concurrency-control decisions without thread scheduling noise.
"""

from __future__ import annotations

import random
import time
from dataclasses import dataclass

from ssilab import Database, TransactionAborted

N_KEYS = 50
HOT_KEYS = 2


def keys() -> list[str]:
    return [f"k:{i:03d}" for i in range(N_KEYS)]


def pick_keys(rng: random.Random, hot: float) -> tuple[str, str]:
    names = keys()

    def one() -> str:
        if rng.random() < hot:
            return names[rng.randrange(HOT_KEYS)]
        return names[rng.randrange(N_KEYS)]

    first = one()
    second = one()
    while second == first:
        second = one()
    return first, second


@dataclass
class Result:
    commits: int
    aborts: int
    write_conflicts: int
    serialization_failures: int
    seconds: float
    peak_siread: int = 0

    @property
    def abort_rate(self) -> float:
        total = self.commits + self.aborts
        return self.aborts / total if total else 0.0

    @property
    def retries_per_commit(self) -> float:
        return self.aborts / self.commits if self.commits else 0.0

    @property
    def throughput(self) -> float:
        return self.commits / self.seconds if self.seconds else 0.0


def run_engine(isolation: str, hot: float, commits: int = 2000, clients: int = 8,
               seed: int = 1, siread_cap: int | None = None, reads: int = 2) -> Result:
    rng = random.Random(seed)
    db = Database(isolation, {k: 0 for k in keys()}, siread_cap=siread_cap)
    # Each client: (txn, key list, step index)
    clients_state = []

    def new_program():
        ks = list(pick_keys(rng, hot))
        while len(ks) < reads:
            k = keys()[rng.randrange(N_KEYS)]
            if k not in ks:
                ks.append(k)
        return ks

    for _ in range(clients):
        clients_state.append([db.begin(), new_program(), 0])
    done = 0
    peak = 0
    started = time.perf_counter()
    while done < commits:
        state = clients_state[rng.randrange(clients)]
        txn, ks, step = state
        try:
            if step < len(ks):
                txn.get(ks[step])
            elif step == len(ks):
                txn.put(ks[0], (txn.get(ks[0]) or 0) + 1)
            else:
                txn.commit()
                done += 1
                state[:] = [db.begin(), new_program(), 0]
                continue
            state[2] += 1
        except TransactionAborted:
            state[:] = [db.begin(), ks, 0]
        peak = max(peak, db.siread_records())
    elapsed = time.perf_counter() - started
    s = db.stats
    return Result(s.committed, s.write_conflicts + s.serialization_failures, s.write_conflicts,
                  s.serialization_failures, elapsed, peak)


def run_postgres(dsn: str, level: str, hot: float, seconds: float = 5.0, clients: int = 8,
                 seed: int = 1) -> Result:
    import threading

    import psycopg
    from psycopg import errors

    from ssilab.pg import LEVEL_SQL, reset

    reset(dsn, {k: 0 for k in keys()})
    lock = threading.Lock()
    totals = {"commits": 0, "ww": 0, "ssi": 0}
    deadline = time.perf_counter() + seconds

    def worker(n: int) -> None:
        rng = random.Random(seed * 1000 + n)
        with psycopg.connect(dsn, autocommit=True) as conn:
            ks = pick_keys(rng, hot)
            while time.perf_counter() < deadline:
                try:
                    conn.execute(f"BEGIN ISOLATION LEVEL {LEVEL_SQL[level]}")
                    a = conn.execute("SELECT value FROM kv WHERE key = %s", (ks[0],)).fetchone()[0]
                    conn.execute("SELECT value FROM kv WHERE key = %s", (ks[1],)).fetchone()
                    conn.execute("UPDATE kv SET value = %s WHERE key = %s", (a + 1, ks[0]))
                    conn.execute("COMMIT")
                    with lock:
                        totals["commits"] += 1
                    ks = pick_keys(rng, hot)
                except errors.SerializationFailure as exc:
                    conn.execute("ROLLBACK")
                    concurrent_update = "concurrent update" in str(exc)
                    with lock:
                        totals["ww" if concurrent_update else "ssi"] += 1
                except errors.DeadlockDetected:
                    conn.execute("ROLLBACK")
                    with lock:
                        totals["ww"] += 1

    threads = [threading.Thread(target=worker, args=(n,)) for n in range(clients)]
    started = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - started
    return Result(totals["commits"], totals["ww"] + totals["ssi"], totals["ww"], totals["ssi"], elapsed)
