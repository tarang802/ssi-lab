"""Exceptions raised by the engine.

Both abort errors carry ``sqlstate = "40001"``, the code PostgreSQL uses for
``serialization_failure``. Client code that already retries on 40001 against
PostgreSQL can retry on :class:`TransactionAborted` here in the same way.
"""

from __future__ import annotations


class TransactionError(Exception):
    """Base class for every error the engine raises."""

    sqlstate: str | None = None


class TransactionClosed(TransactionError):
    """An operation was attempted on a transaction that already finished."""


class ReadOnlyTransaction(TransactionError):
    """A write was attempted in a transaction started with ``read_only=True``."""

    sqlstate = "25006"


class TransactionAborted(TransactionError):
    """The engine aborted the transaction; retrying it may succeed."""

    sqlstate = "40001"

    def __init__(self, message: str, txn_id: int) -> None:
        super().__init__(message)
        self.txn_id = txn_id


class WriteConflict(TransactionAborted):
    """First-committer-wins: a key in the write set was committed by a
    concurrent transaction after this transaction's snapshot was taken."""

    def __init__(self, txn_id: int, key: str) -> None:
        super().__init__(f"txn {txn_id}: concurrent update to {key!r}", txn_id)
        self.key = key


class SerializationFailure(TransactionAborted):
    """Serializable snapshot isolation found a dangerous structure of
    read-write antidependencies involving this transaction."""
