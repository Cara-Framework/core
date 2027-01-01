"""Work an act owes until its end: who may read before it is done
(``before_read``), and whether what it stood on was rolled back
(``DB.transaction_mark``).
"""

from __future__ import annotations

import pytest

from cara.eloquent import before_read, settle_before
from cara.eloquent.connections.ConnectionResolver import (
    ConnectionResolver,
    _get_registry,
    reset_registry,
)


class _FakeConnection:
    """``PostgresConnection``'s transaction-level math."""

    def __init__(self) -> None:
        self.transaction_level = 0
        self.open = 1

    def begin(self):
        self.transaction_level += 1
        return self

    def commit(self):
        self.transaction_level -= 1

    def rollback(self):
        self.transaction_level -= 1

    def close_connection(self):
        return None


@pytest.fixture
def resolver():
    reset_registry()
    made = ConnectionResolver(database_manager=None)
    _get_registry()["app"] = _FakeConnection().begin()
    yield made
    reset_registry()


# -- before_read ---------------------------------------------------------------


def test_only_a_statement_naming_the_table_settles():
    told: list[str] = []
    with before_read("position", lambda: told.append("settled")):
        settle_before("SELECT * FROM position_claim")
        settle_before("SELECT * FROM old_position")
        settle_before("SELECT 1")
        assert told == []
        settle_before("SELECT p.id FROM product p JOIN position x ON x.id = p.id")
        assert told == ["settled"]
        settle_before('UPDATE "position" SET n = 1')
        assert told == ["settled", "settled"]
    settle_before("SELECT * FROM position")
    assert len(told) == 2


# -- the mark of a transaction level --------------------------------------------


def test_a_rolled_back_savepoint_undoes_only_what_was_done_in_it(resolver):
    outer = resolver.transaction_mark("app")
    resolver.begin_transaction("app")
    inner = resolver.transaction_mark("app")
    assert resolver.transaction_mark("app") is inner

    resolver.rollback("app")

    assert inner.undone and not outer.undone
    # The next savepoint of the same depth is another one.
    resolver.begin_transaction("app")
    assert not resolver.transaction_mark("app").undone


def test_a_released_savepoint_is_undone_with_the_level_it_joined(resolver):
    resolver.begin_transaction("app")
    resolver.begin_transaction("app")
    deepest = resolver.transaction_mark("app")
    resolver.commit("app")
    assert not deepest.undone

    resolver.rollback("app")

    assert deepest.undone


def test_what_was_committed_stays_done(resolver):
    resolver.begin_transaction("app")
    mark = resolver.transaction_mark("app")
    resolver.commit("app")
    resolver.commit("app")

    assert not mark.undone
