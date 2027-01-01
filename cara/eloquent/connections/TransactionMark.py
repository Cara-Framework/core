"""``TransactionMark`` — was the work done at this point undone?

``DB.transaction_mark()`` hands out the mark of the transaction level that is
open now. A caller that keeps something in memory beside what it wrote (work it
still owes, a lock it holds) keeps the mark with it and asks ``mark.undone``
later: True once that level, or one it was released into, rolled back. A lock or
a row is gone then, and what stood on it no longer holds.

The resolver moves the marks where it commits and rolls back
(``ConnectionResolver``); nothing is called back and nothing is listed, so a
transaction of thousands of writes pays for none of them.
"""

from __future__ import annotations


class TransactionMark:
    """One transaction level, as it ended: open, released into another, undone."""

    __slots__ = ("_into", "_undone")

    def __init__(self) -> None:
        self._into: TransactionMark | None = None
        self._undone = False

    @property
    def undone(self) -> bool:
        """Whether what was done at this level was rolled back since."""
        mark: TransactionMark | None = self
        while mark is not None:
            if mark._undone:
                return True
            mark = mark._into
        return False

    def release(self, into: TransactionMark) -> None:
        """The level's savepoint was released: its work is ``into``'s now."""
        self._into = into

    def undo(self) -> None:
        """The level rolled back."""
        self._undone = True


__all__ = ["TransactionMark"]
