"""ssilab: an in-memory MVCC transaction engine with snapshot isolation and
serializable snapshot isolation."""

from .engine import Database, Stats, Transaction, retry
from .errors import (
    ReadOnlyTransaction,
    SerializationFailure,
    TransactionAborted,
    TransactionClosed,
    TransactionError,
    WriteConflict,
)
from . import graph, oracle
from .history import History
from .runner import Abort, Begin, Commit, Get, Outcome, Put, ScanRange, run
from .store import KeyRange

__version__ = "0.1.0"

__all__ = [
    "Abort",
    "Begin",
    "Commit",
    "Database",
    "Get",
    "History",
    "KeyRange",
    "Outcome",
    "Put",
    "ReadOnlyTransaction",
    "ScanRange",
    "SerializationFailure",
    "Stats",
    "Transaction",
    "TransactionAborted",
    "TransactionClosed",
    "TransactionError",
    "WriteConflict",
    "graph",
    "oracle",
    "retry",
    "run",
]
