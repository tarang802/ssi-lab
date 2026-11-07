# ADR 0001: The serializable snapshot isolation rule

Status: accepted

## Context

Snapshot isolation (SI) never lets a transaction see uncommitted or
later-committed data, and first-committer-wins stops two concurrent
transactions from both writing the same key. That is not enough for
serializability: two transactions can each read what the other is about to
overwrite and both commit (write skew), and a read-only transaction can
observe a state no serial order produces (Fekete, O'Neil & O'Neil, 2004).

Fekete et al. (2005) proved that every non-serializable SI history contains a
*dangerous structure*: two consecutive read-write antidependencies
`T1 -rw-> T2 -rw-> T3` between pairwise-concurrent transactions, where `T1`
and `T3` may be the same transaction. Cahill, Röhm & Fekete (2008) turned this
into a runtime algorithm, SSI: track rw-antidependencies with SIREAD locks and
`inConflict`/`outConflict` flags, and abort a transaction when it would become
a pivot with both flags set. Ports & Grittner (2012) describe the version in
PostgreSQL 9.1+, which tracks the actual conflicting transactions instead of
boolean flags and adds two refinements that remove many false positives:

1. **Commit ordering.** A dangerous structure can only be part of a cycle if
   `T3` commits before both `T1` and `T2`. Until then, nothing has to abort.
2. **Read-only transactions.** If `T1` is read-only, the structure can only be
   part of a cycle if `T3` committed before `T1` took its snapshot.

## Decision

ssilab implements the Ports & Grittner variant, at key granularity, with
writes buffered until commit.

**Concurrency.** Transactions `A` and `B` are concurrent when each started
before the other committed: `A.start_ts < B.commit_ts` and
`B.start_ts < A.commit_ts`, with an active transaction's commit timestamp
taken as infinity. Every commit, including a read-only one, takes a fresh
timestamp.

**SIREAD records.** A read of a key (including a read that found no version)
records `(txn, key)`. A scan records `(txn, range)`, so a later insert into
the range is seen. A read that hits the transaction's own buffered write
records nothing: any concurrent writer of that key would fail
first-committer-wins against it anyway. Records outlive the reader's commit
and are dropped once no active transaction overlaps the reader.

**rw-antidependency edges.** `R -rw-> W` is recorded when `R` and `W` are
concurrent, `R` read a key (or scanned a range containing it), and `W` wrote a
newer version of it. Because writes are buffered, there are exactly two ways
to discover an edge:

* *At read time*: `R` reads a key and the store holds a version committed
  after `R`'s snapshot. Its creator `W` is concurrent by construction.
* *At commit time*: `W` commits a key on which a concurrent `R` holds a
  SIREAD record (key or range).

Each transaction keeps its `in_conflicts` and `out_conflicts` sets; the
spec's `in_conflict` and `out_conflict` flags are these sets being non-empty.

**Dangerous structure.** `I -rw-> P -rw-> O` is dangerous when all of:

* `O` has committed;
* `O` committed before `P` (or `P` is still active);
* `I is O`, or `O` committed no later than `I` (or `I` is still active);
* if `I` is not `O` and `I` is known to be read-only (declared with
  `read_only=True`, or committed without writing), `O` committed at or before
  `I`'s snapshot.

**When to check, and whom to abort.** The structure is checked whenever one of
its parts appears:

* When `P` commits, after adding edges from its write set: if any
  `I in P.in_conflicts` and `O in P.out_conflicts` form a dangerous structure,
  `P` aborts with `SerializationFailure`.
* When a read creates `R -rw-> W` with `W` already committed: if `W` is a
  committed pivot whose `out_conflicts` make `R -> W -> O` dangerous, `R`
  aborts, since it is the only transaction that can still be aborted. If `R`
  is itself now a pivot `I -> R -> W` with `W` committed first, `R` aborts
  early instead of waiting for its commit.

This covers every dangerous structure. If `P` commits after both edges exist
and `O` has committed, the commit check finds it. Otherwise something happens
after `P` commits. That cannot be `O` committing, since then `O` did not commit
first. It cannot be the edge `P -> O` appearing: `P`'s reads happen before its
commit, and `O`'s commit-time detection runs before `O` commits, which is
already earlier than `P`'s commit. So the only possible event is the edge
`I -> P` appearing through `I`'s read, which the read-time check catches.

`SerializationFailure` and `WriteConflict` both carry SQLSTATE `40001`, as
in PostgreSQL.

## Consequences

* The rule is conservative. A dangerous structure is necessary for a cycle,
  but not sufficient. ssilab measures false positives against the exact
  dependency graph rather than hiding them.
* Commit ordering and the read-only refinement each have a test that fails
  if the refinement is removed.
* Correctness is checked independently: the brute-force oracle must accept
  every committed history produced under `serializable` across Hypothesis
  and seeded random schedules.
* Not implemented from PostgreSQL: summarizing old committed transactions
  into a single record, page- and relation-level predicate locks on indexes,
  and safe snapshots / `DEFERRABLE` read-only transactions.

## References

* A. Fekete, E. O'Neil, P. O'Neil. *A Read-Only Transaction Anomaly Under
  Snapshot Isolation.* SIGMOD Record 33(3), 2004.
* A. Fekete, D. Liarokapis, E. O'Neil, P. O'Neil, D. Shasha. *Making Snapshot
  Isolation Serializable.* ACM TODS 30(2), 2005.
* M. J. Cahill, U. Röhm, A. D. Fekete. *Serializable Isolation for Snapshot
  Databases.* SIGMOD 2008.
* M. J. Cahill. *Serializable Isolation for Snapshot Databases.* PhD thesis,
  University of Sydney, 2009.
* D. R. K. Ports, K. Grittner. *Serializable Snapshot Isolation in
  PostgreSQL.* PVLDB 5(12), 2012.
