# ssilab

An in-memory transaction engine that implements multi-version concurrency
control with **snapshot isolation**, then **serializable snapshot isolation
(SSI)** on top. A brute-force oracle checks every history it produces, and
the same scenarios run against PostgreSQL 16 for comparison.

Snapshot isolation is what most databases call REPEATABLE READ, and it still
allows anomalies like write skew. ssilab reproduces those anomalies
deterministically, shows SSI preventing them, and measures what that costs.

```python
from ssilab import Database, SerializationFailure

db = Database("serializable", {"oncall:alice": 1, "oncall:bob": 1})
alice, bob = db.begin(), db.begin()
for tx, me in ((alice, "alice"), (bob, "bob")):
    if tx.get("oncall:alice") + tx.get("oncall:bob") >= 2:
        tx.put(f"oncall:{me}", 0)          # "someone else is on call, I can leave"
alice.commit()
try:
    bob.commit()
except SerializationFailure as exc:        # SQLSTATE 40001, retry it
    print(exc.sqlstate, exc)
```

With `Database("snapshot", ...)`, both commit and nobody is left on call.

## What it guarantees

Each guarantee is checked by tests:

| Guarantee | Test |
|---|---|
| No dirty reads; reads are repeatable within a transaction | `tests/test_visibility.py` |
| Lost update is prevented (first-committer-wins) | `test_write_conflicts.py::test_lost_update_is_prevented` |
| Write skew happens under snapshot isolation and is prevented under SSI | `test_write_skew_is_allowed_under_snapshot_isolation`, `test_ssi.py::test_write_skew_is_prevented_under_ssi` |
| Random schedules: the oracle finds violations under snapshot isolation and none under SSI | `test_oracle.py`, `test_ssi.py::test_ssi_histories_are_always_serializable` (Hypothesis) |
| An aborted transaction leaves no versions behind | `test_visibility.py::test_aborted_transaction_leaves_no_versions` |
| PostgreSQL's outcomes match the expected table for every scenario | `tests/test_postgres.py` |

## Engine vs. PostgreSQL

The same interleavings, run step by step on the engine and on PostgreSQL 16
(one connection per transaction). Regenerate with
`SSILAB_PG_DSN=... python -m ssilab.compare`.

| Scenario | engine snapshot | PostgreSQL REPEATABLE READ | engine serializable | PostgreSQL SERIALIZABLE |
|---|---|---|---|---|
| `doctors_on_call` | all commit | all commit | aborts bob | aborts bob |
| `lost_update` | aborts t2 | aborts t2 | aborts t2 | aborts t2 |
| `read_only_anomaly` | all commit | all commit | aborts withdraw | aborts withdraw |
| `phantom` | all commit | all commit | aborts t2 | aborts t2 |
| `long_reader` | all commit | all commit | all commit | all commit |
| `hot_counter` | aborts t2, t3 | aborts t2, t3 | aborts t2, t3 | aborts t2, t3 |

Final states match too. The scenarios live in
[`src/ssilab/scenarios.py`](src/ssilab/scenarios.py):

- **doctors_on_call**: write skew. Each doctor leaves if the other is on call.
- **lost_update**: two deposits on one balance.
- **read_only_anomaly**: from Fekete, O'Neil & O'Neil (2004). A read-only report sees a
  deposit but not the withdrawal that was charged a fee because it ran before the deposit.
- **phantom**: two transactions check that a room is free with a range scan, then both book it.
- **long_reader**: a reader keeps its snapshot while three writers update the key it read.
- **hot_counter**: three increments of one counter at once.

## How it works

- **Store**: a version chain per key, `(value, created_by, begin_ts, end_ts)`.
  Writes are buffered in the transaction and installed at commit with a
  fresh timestamp.
- **Visibility**: a read returns the transaction's own write, or else the newest
  version committed at or before its `start_ts`.
- **First-committer-wins**: at commit, any key in the write set with a version
  newer than `start_ts` aborts the transaction with `WriteConflict`.
- **SSI**: reads leave SIREAD records (keys, and key ranges for scans).
  rw-antidependencies between concurrent transactions are found at read time
  and at the writer's commit. A dangerous structure `T1 -> T2 -> T3`, where T3
  committed first, aborts a transaction with `SerializationFailure`. The rule
  and why it is complete are in
  [docs/adr/0001-ssi-rule.md](docs/adr/0001-ssi-rule.md). It follows Ports &
  Grittner (PostgreSQL), including the commit-ordering and read-only refinements.
- **Cleanup**: versions no active snapshot can see are pruned. SIREAD records
  and conflict edges are dropped once no active transaction overlaps their owner.
  `siread_cap` coarsens per-transaction tracking from keys to key groups to the
  whole relation.

Two independent checkers judge the engine from recorded histories only:

- `ssilab.oracle.check(history)` enumerates serial orders of up to 8 committed
  transactions and looks for one that reproduces every read and the final state.
- `ssilab.graph.build(history)` builds the exact ww/wr/rw dependency graph,
  with no size limit, and finds cycles. It is the reference for counting SSI false positives.

## Results

Full tables and the environment are in [results/benchmarks.md](results/benchmarks.md),
from Python 3.13 on Windows 11, with PostgreSQL 16.15 in Docker on the same machine.

- **Contention.** With 8 concurrent read-two-increment-one transactions, raising the
  hot-key share from 0 to 0.9 takes the engine's abort rate from 11% to 69% under
  snapshot isolation and from 14% to 78% under SSI. PostgreSQL shows the same shape:
  7% to 74% at REPEATABLE READ, 9% to 84% at SERIALIZABLE. SSI's extra cost is
  0.03 to 1.3 retries per commit.
- **False positives.** SSI is conservative. Over random schedules, 22% to 41% of SSI
  aborts happened in schedules that would have been serializable anyway. The share
  grows with the number of concurrent transactions.
- **SIREAD cap.** When each transaction reads 8 keys, a cap below 8 cuts peak SIREAD
  records from 137 to 12, but the abort rate rises from 50% to 83%.

## Running it

```bash
pip install -e ".[test,postgres]"
pytest                                   # engine, oracle, graph, scenarios
docker run -d --name ssilab-pg -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=ssilab -p 55440:5432 postgres:16
SSILAB_PG_DSN=postgresql://postgres:postgres@localhost:55440/ssilab pytest tests/test_postgres.py
SSILAB_PG_DSN=postgresql://postgres:postgres@localhost:55440/ssilab python benchmarks/run.py
```

Requires Python 3.12+. The engine has no runtime dependencies. psycopg is
only needed for the PostgreSQL harness.

## API

```python
db = Database(isolation="snapshot" | "serializable", initial={...}, siread_cap=None)
tx = db.begin(read_only=False)
tx.get(key); tx.put(key, value); tx.scan(KeyRange("a", "m")); tx.commit(); tx.abort()
db.run(fn, max_attempts=10)              # retry fn(tx) on WriteConflict / SerializationFailure
run(steps, db)                           # deterministic interleaving: [("t1", Get("x")), ("t2", Put(...)), ...]
```

## Scope

Not included: durability or a write-ahead log, indexes, SQL, distributed
transactions, or full predicate locking (scans lock a key range).

## License

MIT
