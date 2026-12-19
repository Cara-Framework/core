"""Statements the grammar still compiled wrong (cold hunt, 2026-12-19).

* a group holding only empty groups compiled to ``WHERE ()``: the skip of an
  empty group looked one level deep;
* on SQLite, ``limit(0).offset(n)`` compiled to ``LIMIT -1 OFFSET n`` and
  returned every row after ``n``; zero was read as "no limit";
* an aggregate alias was spliced in raw, so ``aggregate("SUM",
  "orders.total")`` compiled to ``AS orders.total``;
* the join maps held keywords no database accepts (``OUTER JOIN``,
  ``LEFT INNER JOIN``), and SQLite rewrote ``RIGHT JOIN`` to ``LEFT JOIN``,
  so the test dialect kept the other side's rows.

SQL is compiled with both grammars; the SQLite cases are also executed
against a file-backed SQLite database.
"""

from __future__ import annotations

import sqlite3

import pytest

from cara.eloquent import DatabaseManager
from cara.eloquent.query import QueryBuilder
from cara.eloquent.query.grammars import PostgresGrammar, SQLiteGrammar
from cara.exceptions import InvalidArgumentException
from cara.testing.FacadeSwap import swap


@pytest.fixture(autouse=True)
def manager(tmp_path):
    path = tmp_path / "grammar.sqlite"
    raw = sqlite3.connect(path)
    raw.executescript(
        """
        CREATE TABLE users (id INTEGER PRIMARY KEY, team_id INTEGER, score INTEGER);
        CREATE TABLE teams (id INTEGER PRIMARY KEY);
        INSERT INTO users (id, team_id, score) VALUES
            (1, 1, 10), (2, 1, 20), (3, 2, 30), (4, NULL, 40);
        INSERT INTO teams (id) VALUES (1), (2), (3);
        """
    )
    raw.commit()
    raw.close()

    dm = DatabaseManager("app", {"app": {"driver": "sqlite", "database": str(path)}})
    with swap("DB", dm):
        yield dm


def _pg(table: str = "users") -> QueryBuilder:
    return QueryBuilder(grammar=PostgresGrammar, connection="app", table=table)


def _lite(table: str = "users") -> QueryBuilder:
    return QueryBuilder(grammar=SQLiteGrammar, connection="app", table=table)


def _compiled(builder: QueryBuilder) -> tuple[str, list]:
    sql = builder.to_qmark()
    return sql, list(builder._bindings)


# ── nested empty groups ─────────────────────────────────────────────


@pytest.mark.parametrize("make", [_pg, _lite])
def test_a_group_of_empty_groups_is_no_predicate(make):
    nothing = make().where(
        lambda q: q.where(lambda r: r.when(False, lambda s: s.where("id", 9)))
    )

    assert _compiled(nothing.where("team_id", 2)) == (
        'SELECT * FROM "users" WHERE "users"."team_id" = \'?\'',
        [2],
    )


@pytest.mark.parametrize("make", [_pg, _lite])
def test_a_nested_group_with_a_predicate_still_constrains(make):
    sql, bindings = _compiled(
        make()
        .where(lambda q: q.where(lambda r: r).where(lambda r: r.where("id", 1)))
        .where("team_id", 2)
    )

    assert sql == (
        'SELECT * FROM "users" WHERE ( ("users"."id" = \'?\')) '
        'AND "users"."team_id" = \'?\''
    )
    assert bindings == [1, 2]


def test_a_group_of_empty_groups_runs_on_sqlite():
    rows = _lite().where(lambda q: q.where(lambda r: r)).where("team_id", 2).get()

    assert [row["id"] for row in rows] == [3]


# ── limit(0) with an offset ─────────────────────────────────────────


def test_limit_zero_with_an_offset_returns_no_rows_on_sqlite():
    assert _compiled(_lite().limit(0).offset(1))[0] == (
        'SELECT * FROM "users" LIMIT 0 OFFSET 1'
    )
    assert list(_lite().limit(0).offset(1).get()) == []


def test_an_offset_without_a_limit_still_reads_every_row_after_it_on_sqlite():
    assert _compiled(_lite().offset(1))[0] == 'SELECT * FROM "users" LIMIT -1 OFFSET 1'
    assert len(list(_lite().order_by("id").offset(1).get())) == 3


def test_limit_and_offset_keep_their_values_on_sqlite():
    rows = _lite().order_by("id").limit(2).offset(1).get()

    assert [row["id"] for row in rows] == [2, 3]


def test_limit_zero_with_an_offset_on_postgres():
    assert _compiled(_pg().limit(0).offset(1))[0] == (
        'SELECT * FROM "users" LIMIT 0 OFFSET 1'
    )


# ── aggregate aliases ───────────────────────────────────────────────


@pytest.mark.parametrize("make", [_pg, _lite])
def test_a_dotted_aggregate_column_gets_a_quoted_last_segment_alias(make):
    builder = make()
    builder.aggregate("SUM", "users.score")

    assert _compiled(builder)[0] == (
        'SELECT SUM("users"."score") AS "score" FROM "users"'
    )


@pytest.mark.parametrize("make", [_pg, _lite])
def test_an_aggregate_alias_is_a_quoted_identifier(make):
    builder = make()
    builder.aggregate("SUM", "score", alias='a b"c')

    assert _compiled(builder)[0] == (
        'SELECT SUM("users"."score") AS "a b""c" FROM "users"'
    )


def test_a_dotted_aggregate_runs_on_sqlite():
    builder = _lite()
    builder.aggregate("SUM", "users.score")

    assert builder.first()["score"] == 100


def test_the_aggregate_helpers_still_answer():
    assert _lite().count() == 4
    assert _lite().sum("score") == 100
    assert _lite().where("team_id", 1).max("score") == 20


# ── join keywords ───────────────────────────────────────────────────


@pytest.mark.parametrize("make", [_pg, _lite])
@pytest.mark.parametrize(
    ("clause", "keyword"),
    [
        ("inner", "INNER JOIN"),
        ("join", "INNER JOIN"),
        ("left", "LEFT JOIN"),
        ("right", "RIGHT JOIN"),
        ("full", "FULL OUTER JOIN"),
    ],
)
def test_every_join_clause_compiles_to_a_valid_keyword(make, clause, keyword):
    sql = make().join("teams", "users.team_id", "=", "teams.id", clause=clause)

    assert _compiled(sql)[0] == (
        f'SELECT * FROM "users" {keyword} "teams" ON "users"."team_id" = "teams"."id"'
    )


@pytest.mark.parametrize("clause", ["outer", "left_inner", "right_inner", "cross"])
def test_an_unknown_join_clause_is_refused_when_the_join_is_added(clause):
    with pytest.raises(InvalidArgumentException):
        _pg().join("teams", "users.team_id", "=", "teams.id", clause=clause)


def test_a_right_join_keeps_the_right_side_on_sqlite():
    rows = (
        _lite()
        .select("teams.id")
        .right_join("teams", "users.team_id", "=", "teams.id")
        .where_null("users.id")
        .get()
    )

    # Team 3 has no user: only a RIGHT JOIN keeps it. The old LEFT JOIN
    # kept user 4 (no team) instead.
    assert [row["id"] for row in rows] == [3]
