"""A scalar aggregate over a DISTINCT or grouped builder, executed.

``select("owner_id").distinct().count()`` compiled ``SELECT DISTINCT
owner_id, COUNT(*)``: PostgreSQL refuses it ("must appear in the GROUP BY
clause") and SQLite counted every row. ``group_by(...).sum(...)`` and
``group_by(...).count()`` read one row of the grouped result, so they
answered the FIRST group's value. Now:

* ``count()`` answers how many rows the query returns:
  ``SELECT COUNT(*) FROM (<the query>) AS cara_aggregate``.
* An aggregate of a column a DISTINCT query selects has its plain meaning
  over the distinct rows.
* Any other scalar aggregate (one per group, or of a column the DISTINCT
  query does not select) raises ``QueryException`` and leaves the builder
  as it was.

Runs on SQLite always, and on PostgreSQL in a scratch database as its owner
(it creates its table), from ``commons/cara``::

    ../../api/scripts/test-env.sh --db <label> --role owner -- \
        env PYTHONPATH=. ../../api/venv/bin/python -m pytest -q <this file>
"""

from __future__ import annotations

import os
import sqlite3

import pytest

from cara.configuration import Configuration
from cara.eloquent import DatabaseManager
from cara.eloquent.query import QueryBuilder
from cara.eloquent.query.grammars import PostgresGrammar, SQLiteGrammar
from cara.exceptions import QueryException
from cara.testing.FacadeSwap import swap

TABLE = "cara_aggregate_selection_item"
ROWS = "(1, 1, 10), (2, 1, 5), (3, 2, 100), (4, 3, 7), (5, NULL, 7)"

# The table is created here, so the run connects as a role that may create
# one: the owner (``--role owner`` sets ``DB_ROLE=owner``) or the superuser
# (``--role superuser`` unsets ``DB_USERNAME``). The default runtime role may
# not (``permission denied for schema public``): its run skips, not errors.
_CREATES_TABLES = os.getenv("DB_ROLE") == "owner" or not os.getenv("DB_USERNAME")
_POSTGRES_READY = (
    os.getenv("CARA_RUN_INTEGRATION") == "1"
    and os.getenv("DB_DATABASE", "").startswith("synk_scratch_")
    and _CREATES_TABLES
)


def _sqlite(tmp_path):
    path = tmp_path / "aggregate.sqlite"
    raw = sqlite3.connect(path)
    raw.executescript(
        f"CREATE TABLE {TABLE} (id INTEGER PRIMARY KEY, owner_id INTEGER, n INTEGER);"
        f"INSERT INTO {TABLE} (id, owner_id, n) VALUES {ROWS};"
    )
    raw.commit()
    raw.close()
    return DatabaseManager("app", {"app": {"driver": "sqlite", "database": str(path)}})


def _postgres():
    owner = os.getenv("DB_ROLE") == "owner"
    user = os.getenv("DB_MIGRATION_USERNAME" if owner else "DB_USERNAME")
    password = os.getenv("DB_MIGRATION_PASSWORD" if owner else "DB_PASSWORD", "")
    return DatabaseManager(
        "app",
        {
            "app": {
                "driver": "postgres",
                "host": os.getenv("DB_HOST", "localhost"),
                "database": os.environ["DB_DATABASE"],
                "user": user or os.getenv("USER"),
                "password": password,
                "port": int(os.getenv("DB_PORT", "5432")),
                "prefix": "",
            }
        },
    )


@pytest.fixture(
    params=[
        "sqlite",
        pytest.param(
            "postgres",
            marks=pytest.mark.skipif(
                not _POSTGRES_READY,
                reason=(
                    "set CARA_RUN_INTEGRATION=1, DB_DATABASE named synk_scratch_* "
                    "and a role that may create a table (--role owner)"
                ),
            ),
        ),
    ]
)
def grammar(request, tmp_path):
    if not Configuration._instance:
        Configuration.empty()
    if request.param == "sqlite":
        with swap("DB", _sqlite(tmp_path)):
            yield SQLiteGrammar
        return
    manager = _postgres()
    with swap("DB", manager):
        manager.statement(f"DROP TABLE IF EXISTS {TABLE}")
        manager.statement(
            f"CREATE TABLE {TABLE} (id int PRIMARY KEY, owner_id int, n int)"
        )
        manager.statement(f"INSERT INTO {TABLE} (id, owner_id, n) VALUES {ROWS}")
        try:
            yield PostgresGrammar
        finally:
            manager.statement(f"DROP TABLE IF EXISTS {TABLE}")


def _items(grammar) -> QueryBuilder:
    return QueryBuilder(grammar=grammar, connection="app", table=TABLE)


def test_count_of_a_distinct_query_is_the_number_of_rows_it_returns(grammar):
    # Owners 1, 1, 2, 3 and NULL: four distinct rows, three non-null owners.
    assert _items(grammar).select("owner_id").distinct().count() == 4
    assert _items(grammar).select("owner_id").distinct().count("owner_id") == 3
    assert _items(grammar).distinct().count() == 5


def test_count_of_a_grouped_query_is_the_number_of_groups(grammar):
    assert _items(grammar).select("owner_id").group_by("owner_id").count() == 4
    narrowed = _items(grammar).where("n", "<", 50).select("owner_id")
    assert narrowed.group_by("owner_id").count() == 3


def test_an_aggregate_of_a_selected_column_reads_the_distinct_rows(grammar):
    assert _items(grammar).select("n").distinct().sum("n") == 122
    assert _items(grammar).select(f"{TABLE}.n").distinct().max(f"{TABLE}.n") == 100
    assert _items(grammar).select_raw("n * 2 AS twice").distinct().sum("twice") == 244


def test_a_distinct_count_keeps_its_window_and_drops_its_order(grammar):
    ordered = _items(grammar).select("owner_id").distinct().order_by("owner_id")
    assert ordered.count() == 4
    windowed = _items(grammar).select("owner_id").distinct().order_by("owner_id")
    assert windowed.limit(2).count() == 2


@pytest.mark.parametrize(
    "aggregate",
    [
        lambda q: q.select("owner_id").group_by("owner_id").sum("n"),
        lambda q: q.select("owner_id").group_by("owner_id").count("owner_id"),
        lambda q: q.select("owner_id").distinct().sum("n"),
        lambda q: q.distinct().max("n"),
    ],
    ids=["grouped-sum", "grouped-count-column", "distinct-unselected", "distinct-star"],
)
def test_an_aggregate_without_one_answer_is_refused(grammar, aggregate):
    builder = _items(grammar)

    with pytest.raises(QueryException, match="grouped|DISTINCT"):
        aggregate(builder)

    # Refused before anything ran: the builder still holds the whole query.
    assert len(builder.get()) in (4, 5)


def test_a_derived_count_leaves_the_builder_reset(grammar):
    builder = _items(grammar).select("owner_id").distinct().order_by("owner_id")

    assert builder.count() == 4

    assert builder._distinct is False
    assert builder._columns == ()
    assert builder._order_by == ()
