"""Builder defects of the 2026-12-19 cold hunt (lane cara-query-1).

Each test plays the losing call against a file-backed SQLite database (or,
for PostgreSQL-only syntax, compares the compiled statement):

* the executed statement collapsed space runs inside the caller's quoted
  text (``TRANSLATE(x, '._', '  ')`` ran with one space, deleting every
  ``_``) and ``dump_sql()`` rewrote ``,)`` inside raw fragments;
* ``clone()`` dropped the row lock, its modifiers and the unions;
* a derived builder (``new()`` / ``clone()``) had none of the model's
  local scopes;
* ``with_count`` / ``with_sum`` with a constraint callback raised TypeError;
* ``when()`` overwrote a callback's defaulted second parameter;
* ``chunk()`` / ``lazy()`` ignored the caller's LIMIT / OFFSET;
* ``chunk_by_id`` stopped after one chunk when the key was not selected,
  answering "all processed";
* an aggregate over a LIMIT / OFFSET query answered the wrong number, and
  kept the row lock;
* a union compiled its ORDER BY / LIMIT between the arms;
* ``value()`` / ``pluck()`` answered None for a qualified column;
* ``update({})`` on a table builder answered the builder;
* a loaded model's ``increment()`` left the model stale, ``updated`` unfired;
* an eager dict spec lost its nested list and put a dotted key's callback
  on the head relation;
* a builder's ``find([ids])`` answered one row.
"""

from __future__ import annotations

import sqlite3

import pytest

from cara.configuration import Configuration
from cara.eloquent import DatabaseManager
from cara.eloquent.connections.SQLiteConnection import SQLiteConnection
from cara.eloquent.models.Model import Model
from cara.eloquent.query import QueryBuilder
from cara.eloquent.query.grammars import PostgresGrammar, SQLiteGrammar
from cara.eloquent.relationships import belongs_to, has_many
from cara.exceptions import QueryException
from cara.testing.FacadeSwap import swap

_HEARD: list[str] = []


class _Observer:
    def updated(self, model):
        _HEARD.append("updated")


class _Team(Model):
    __table__ = "team"
    __fillable__ = ["*"]
    __timestamps__ = False


class _Owner(Model):
    __table__ = "owner"
    __fillable__ = ["*"]
    __timestamps__ = False

    @belongs_to("team_id", "id")
    def team(self):
        return _Team

    @has_many("owner_id", "id")
    def items(self):
        return _Item


class _Item(Model):
    __table__ = "item"
    __fillable__ = ["*"]

    @belongs_to("owner_id", "id")
    def owner(self):
        return _Owner

    def scope_named(self, query, name):
        return query.where("name", name)


@pytest.fixture(autouse=True)
def manager(tmp_path):
    if not Configuration._instance:
        Configuration.empty()
    path = tmp_path / "builder.sqlite"
    raw = sqlite3.connect(path)
    raw.executescript(
        """
        CREATE TABLE team (id INTEGER PRIMARY KEY, name TEXT);
        CREATE TABLE owner (id INTEGER PRIMARY KEY, team_id INTEGER, name TEXT);
        CREATE TABLE item (id INTEGER PRIMARY KEY, owner_id INTEGER, name TEXT,
                           n INTEGER, created_at TEXT, updated_at TEXT);
        INSERT INTO team (id, name) VALUES (1, 'red'), (2, 'blue');
        INSERT INTO owner (id, team_id, name) VALUES (1, 1, 'ann'), (2, 2, 'bob');
        INSERT INTO item (id, owner_id, name, n, created_at, updated_at) VALUES
            (1, 1, 'a  b', 1, '2026-01-01', '2026-01-01'),
            (2, 1, 'stock_import', 2, '2026-01-01', '2026-01-01'),
            (3, 2, 'x', 3, '2026-01-01', '2026-01-01'),
            (4, 2, 'x', 4, '2026-01-01', '2026-01-01'),
            (5, 2, 'y', 5, '2026-01-01', '2026-01-01');
        """
    )
    raw.commit()
    raw.close()
    dm = DatabaseManager("app", {"app": {"driver": "sqlite", "database": str(path)}})
    _HEARD.clear()
    _Item.observe(_Observer())
    try:
        with swap("DB", dm):
            yield dm
    finally:
        Model.__observers__.pop(_Item, None)
        _HEARD.clear()


@pytest.fixture
def statements(monkeypatch):
    seen: list[str] = []
    original = SQLiteConnection.statement

    def counting(self, query, bindings=()):
        seen.append(query)
        return original(self, query, bindings)

    monkeypatch.setattr(SQLiteConnection, "statement", counting)
    return seen


def _table(grammar=SQLiteGrammar, table: str = "item") -> QueryBuilder:
    return QueryBuilder(grammar=grammar, connection="app", table=table)


def _ids(rows) -> list[int]:
    return [int(row["id"] if isinstance(row, dict) else row.id) for row in rows]


# ── 01: quoted text is executed byte for byte ───────────────────────


@pytest.mark.parametrize("grammar", [PostgresGrammar, SQLiteGrammar])
def test_the_executed_statement_keeps_space_runs_in_quoted_text(grammar):
    sql = (
        _table(grammar)
        .select_raw("replace(name, '_', '  ') AS label")
        .where_raw("name = 'a  b' OR \"name\" = 'stock_import'")
        .to_qmark()
    )

    assert "'  '" in sql
    assert "'a  b'" in sql
    assert "  " not in sql.replace("'  '", "Q").replace("'a  b'", "Q")


def test_a_raw_literal_with_two_spaces_finds_its_row():
    rows = _table().where_raw("name = 'a  b'").get()
    labels = _table().select_raw("replace(name, '_', '  ') AS label").where("id", 2)

    assert _ids(rows) == [1]
    assert labels.first()["label"] == "stock  import"


def test_dump_sql_is_the_executed_statement():
    builder = _table(PostgresGrammar).where_raw("name = 'a,)b'")
    union = (
        _table(PostgresGrammar)
        .select("id")
        .union(_table(PostgresGrammar, "owner").select("id"))
    )

    assert "'a,)b'" in builder.dump_sql()[0]
    assert "UNION" in union.dump_sql()[0]


# ── 02 / 03: a clone carries the whole query and the local scopes ───


def test_a_clone_keeps_the_row_lock_and_the_unions():
    locked = _table(PostgresGrammar).where("id", 1).lock_for_update(skip_locked=True)
    union = (
        _table(PostgresGrammar)
        .select("id")
        .union(_table(PostgresGrammar, "owner").select("id"))
    )

    assert locked.clone().to_sql().endswith("FOR UPDATE SKIP LOCKED")
    assert "UNION" in union.clone().to_sql()


def test_derived_builders_keep_the_models_local_scopes():
    grouped = _Item.where(lambda q: q.named("x")).order_by("id").get()
    cloned = _Item.where("id", ">", 3).clone().named("x").get()

    assert _ids(grouped) == [3, 4]
    assert _ids(cloned) == [4]


# ── 04: a constrained relation aggregate ────────────────────────────


def test_with_count_and_with_sum_apply_their_constraint():
    counted = (
        _Owner.with_count({"items": lambda q: q.where("name", "x")}).order_by("id").get()
    )
    summed = _Owner.with_sum("items", "n", callback=lambda q: q.where("name", "x"))

    assert [o.items_count for o in counted] == [0, 2]
    assert [o.items_n_sum for o in summed.order_by("id").get()] == [None, 7]


# ── 05: when() and a defaulted second parameter ─────────────────────


def test_when_leaves_a_defaulted_parameter_alone():
    rows = _table().when(True, lambda q, name="x": q.where("name", name)).get()
    forwarded = _table().when("y", lambda q, value: q.where("name", value)).get()

    assert _ids(rows) == [3, 4]
    assert _ids(forwarded) == [5]


# ── 06 / 07: paging inside the caller's window, keyset needs its key ─


def test_chunk_and_lazy_stay_inside_the_callers_window():
    seen: list[int] = []
    _table().order_by("id").limit(3).offset(1).chunk(
        2, lambda rows: seen.extend(_ids(rows))
    )

    assert seen == [2, 3, 4]
    assert _ids(_table().order_by("id").limit(3).lazy(2)) == [1, 2, 3]


def test_chunk_by_id_without_the_key_refuses_instead_of_stopping():
    seen: list[str] = []

    with pytest.raises(QueryException, match="'id'"):
        _table().select("name").chunk_by_id(2, lambda rows: seen.extend(rows))
    with pytest.raises(QueryException, match="'id'"):
        list(_table().select("name").lazy_by_id(2))
    assert seen == []


# ── 08: aggregates over a window, and no lock ───────────────────────


def test_an_aggregate_counts_the_rows_the_query_returns():
    assert _table().order_by("id").offset(1).limit(3).count() == 3
    assert _table().order_by("id").offset(4).limit(3).count() == 1
    assert _table().order_by("id").limit(2).sum("item.n") == 3
    # DISTINCT and grouped rows: test_aggregate_over_a_distinct_or_grouped_selection.py.


def test_an_aggregate_drops_the_row_lock(statements):
    # PostgreSQL refuses FOR UPDATE with an aggregate; the PostgreSQL grammar
    # runs here on SQLite, which refuses the clause outright.
    assert _table(PostgresGrammar).where("id", ">", 1).lock_for_update().count() == 4
    assert "FOR UPDATE" not in statements[-1]


# ── 09: unions ──────────────────────────────────────────────────────


def test_a_union_orders_and_limits_the_whole_result():
    def union():
        return (
            _table()
            .select("id")
            .where("id", "<", 3)
            .union(_table(table="owner").select("id").order_by("id", "desc").limit(1))
        )

    sql = union().order_by("id", "desc").limit(2).to_qmark()

    assert _ids(union().order_by("id", "desc").limit(2).get()) == [2, 1]
    assert sql.endswith('ORDER BY "id" DESC LIMIT 2')
    assert union().first() is not None
    assert union().exists()
    assert union().count() == 2


# ── 10 / 11 / 14: answers of value, pluck, update and find ──────────


def test_value_and_pluck_read_a_qualified_column():
    assert _table().where("id", 3).value("item.id") == 3
    assert list(_table().order_by("id").limit(2).pluck("item.id")) == [1, 2]
    assert dict(_table().where("id", "<", 3).pluck("item.name", "item.id")) == {
        1: "a  b",
        2: "stock_import",
    }


def test_an_empty_table_update_answers_zero():
    assert _table().where("id", 1).update({}) == 0
    assert isinstance(_table().where("id", 1).update({}, dry=True), QueryBuilder)


def test_find_with_a_list_on_a_builder_answers_every_row():
    assert _ids(_Item.where("owner_id", 2).find([3, 4])) == [3, 4]


# ── 12: a loaded model's counter ────────────────────────────────────


def test_increment_refreshes_the_loaded_model_and_fires_updated():
    item = _Item.find(3)

    assert item.increment("n", 2) == 5
    assert item.n == 5
    assert item.updated_at != "2026-01-01"
    assert _HEARD == ["updated"]
    assert item.get_dirty_attributes() == {}


# ── 13: eager dict specs ────────────────────────────────────────────


def test_an_eager_dict_keeps_its_nested_list(statements):
    items = _Item.with_({"owner": ["team"]}).order_by("id").get()
    loaded = len(statements)

    assert [item.owner.team.name for item in items] == ["red"] * 2 + ["blue"] * 3
    assert len(statements) == loaded == 3


def test_a_dotted_eager_callback_constrains_the_last_relation():
    items = _Item.with_({"owner.team": lambda q: q.where("name", "blue")}).get()
    owners = {item.id: item.owner for item in items}

    assert all(owner is not None for owner in owners.values())
    assert owners[1].team is None
    assert owners[3].team.name == "blue"
