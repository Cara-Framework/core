"""Break stage, 2026-12-19, area cara-orm: quoted text the cleanup still rewrites.

``BaseGrammar._clean_statement`` (lane cara-query-1) promises that the
executed statement keeps the caller's quoted text byte for byte, a
dollar-quoted body included (``$tag$..$tag$``). Its pattern reads the tag
through an OPTIONAL group and closes on a backreference to it; in Python a
backreference to a group that took no part never matches, so the anonymous
form ``$$..$$`` (the common one) is not recognised as quoted text and its
space runs are still collapsed. The tagged form holds.
"""

from __future__ import annotations

import pytest

from cara.configuration import Configuration
from cara.eloquent import DatabaseManager
from cara.eloquent.query import QueryBuilder
from cara.eloquent.query.grammars import PostgresGrammar
from cara.testing.FacadeSwap import swap


@pytest.fixture(autouse=True)
def manager(tmp_path):
    if not Configuration._instance:
        Configuration.empty()
    path = tmp_path / "quoted.sqlite"
    dm = DatabaseManager("app", {"app": {"driver": "sqlite", "database": str(path)}})
    with swap("DB", dm):
        yield dm


def _items() -> QueryBuilder:
    return QueryBuilder(grammar=PostgresGrammar, connection="app", table="item")


def test_a_tagged_dollar_quoted_body_keeps_its_spaces():
    sql = _items().where_raw("note = $q$a  b$q$").to_qmark()
    assert "$q$a  b$q$" in sql


def test_an_anonymous_dollar_quoted_body_keeps_its_spaces():
    sql = _items().where_raw("note = $$a  b$$").to_qmark()
    assert "$$a  b$$" in sql
