"""``before_read`` — work owed on a table, done before anybody reads it.

A long act that derives one table from many writes can derive it ONCE, provided
no statement in between reads what is still owed. ``before_read(table, settle)``
is that guarantee, held at the one place every statement passes
(``PostgresScopedReads.statement``): inside the block, a statement of this
context that names ``table`` calls ``settle()`` first. Nobody has to know who
the readers are, and one written later is caught as the first was.

``settle`` runs in the caller's transaction, on the same session; its own
statements may name the table (it says itself that nothing is owed any more
before it writes). A statement that names the table without reading it settles
early, which costs a derivation and never an answer. Work owed when a
``read_scope`` opens cannot be written inside it: the database refuses the
write, loudly.

Generic: no table or domain name lives here; the caller names the table.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

_WATCHED: ContextVar[tuple[tuple[str, re.Pattern[str], Callable[[], Any]], ...]] = (
    ContextVar("cara.eloquent.before_read", default=())
)


@contextmanager
def before_read(table: str, settle: Callable[[], Any]) -> Iterator[None]:
    """Inside the block, ``settle()`` runs before each statement naming ``table``."""
    named = re.compile(rf"(?<!\w){re.escape(table)}(?!\w)")
    token = _WATCHED.set((*_WATCHED.get(), (table, named, settle)))
    try:
        yield
    finally:
        _WATCHED.reset(token)


def settle_before(sql: Any) -> None:
    """Settle what is owed on a table ``sql`` names (the connection's call)."""
    for table, named, settle in _WATCHED.get():
        # The plain search answers "no" for almost every statement.
        if isinstance(sql, str) and table in sql and named.search(sql):
            settle()


__all__ = ["before_read", "settle_before"]
