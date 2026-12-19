"""The isolation level a transaction is OPENED at (``DB.transaction(isolation=...)``).

A level is a property of opening a transaction, never a statement run after
the fact: the resolver hands it to the outermost ``begin`` only, which sets
it before the transaction's first statement. Opened inside a caller's
transaction, the block is a savepoint of it and reads as that transaction
reads.

The members are the three levels PostgreSQL distinguishes (READ UNCOMMITTED
behaves as READ COMMITTED there), spelled as ``SHOW transaction_isolation``
answers. On PostgreSQL the level is ``SET TRANSACTION ISOLATION LEVEL …``,
the transaction's first statement, so it ends with the transaction and never
stays on a pooled session. On SQLite every transaction is serializable: each
level is met by the plain ``BEGIN DEFERRED`` and changes no statement.
"""

from __future__ import annotations

from enum import StrEnum


class Isolation(StrEnum):
    """A transaction isolation level."""

    READ_COMMITTED = "read committed"
    REPEATABLE_READ = "repeatable read"
    SERIALIZABLE = "serializable"


__all__ = ["Isolation"]
