"""Every shape an index can change in, on a real Postgres.

2026-12-29: ``sales_order_effect_awaiting_seller_idx`` kept its old predicate
under a model with a new one and both gates read clean, because the predicate
names its table and the probe was called something else. The declarations here
are built by the server on the probe; the plans are applied by
``schema:apply`` and undone by ``schema:rollback``.

Needs a scratch and a role that may create schemas::

    api/scripts/test-env.sh --db <label> --role superuser -- \\
        ../../api/venv/bin/python -m pytest -q tests/schema/<this file>
"""

from __future__ import annotations

import os
import uuid

import pytest

from cara.schema import (
    declared_checks_by_table,
    declared_indexes_by_table,
    introspect,
    normalize_declared_checks,
    normalize_declared_indexes,
    plan,
    probe_reshapes,
    read_named_ddl,
)

from .test_function_rebuild_postgres import _World

pytestmark = pytest.mark.skipif(
    os.getenv("CARA_RUN_INTEGRATION") != "1"
    or not os.getenv("DB_DATABASE", "").startswith("synk_scratch_"),
    reason="set CARA_RUN_INTEGRATION=1 and DB_DATABASE named synk_scratch_*",
)

_IDX = "orders_open_idx"


class _IndexWorld(_World):
    """The commands' derivation with the index probe in it. Pooling is off, so
    a probe that did not hold its session would find no copy in the next."""

    def live(self, *models: dict):
        live = introspect(self, self.schema)
        live = read_named_ddl(self, live, models, self.schema)
        reshapes = probe_reshapes(models, live)
        live = normalize_declared_checks(
            self, live, declared_checks_by_table(models), self.schema, reshapes
        )
        return normalize_declared_indexes(
            self, live, declared_indexes_by_table(models), self.schema, reshapes
        )

    def plan(self, *models: dict):
        operations, refusals, notices = plan(list(models), self.live(*models))
        return operations, refusals, [n for n in notices if not n.startswith("table")]

    def indexes(self) -> dict[str, str]:
        return dict(
            self.sql(
                "SELECT indexname, indexdef FROM pg_indexes "
                f"WHERE schemaname = '{self.schema}' AND tablename = 'orders'"
            )
        )


@pytest.fixture
def world():
    schema = f"idx_{uuid.uuid4().hex[:8]}"
    opened = _IndexWorld(os.environ["DB_DATABASE"], schema)
    opened.sql(f'CREATE SCHEMA "{schema}"')
    opened.sql(f'SET search_path TO "{schema}"')
    opened.sql(
        "CREATE TABLE schema_operation (LIKE public.schema_operation INCLUDING ALL)"
    )
    opened.sql(
        "CREATE TABLE orders (id bigserial PRIMARY KEY, tenant_id bigint, "
        "status varchar(20), data jsonb)"
    )
    opened.sql(
        "INSERT INTO orders (tenant_id, status, data) VALUES (1, 'open', '{}'), "
        "(2, 'held', '{\"a\": 1}')"
    )
    try:
        yield opened
    finally:
        opened.sql(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        opened.connection.close()


def _model(*statements: str, status: str = "status", **extra) -> dict:
    return {
        "name": "Order",
        "table": "orders",
        "has_fields_method": True,
        "fields": {
            "id": {"type": "big_increments", "params": {}},
            "tenant_id": {"type": "big_integer", "params": {"nullable": True}},
            status: {"type": "string", "params": {"nullable": True, "length": 20}},
            "data": {"type": "jsonb", "params": {"nullable": True}},
        },
        "indexes": [{"name": f"entry_{i}", "up": up} for i, up in enumerate(statements)],
        **extra,
    }


def _index(rest: str, unique: str = "") -> str:
    return f"CREATE {unique}INDEX CONCURRENTLY IF NOT EXISTS {_IDX} ON orders {rest}"


def _deploy(world, statement: str) -> None:
    world.sql(statement.replace("CONCURRENTLY ", ""))


_BASE = _index("(tenant_id, id) WHERE status IN ('open', 'held')")
_QUALIFIED = _index(
    "(tenant_id, id) WHERE jsonb_path_exists(orders.data, '$.a ? (@ == 1)')"
)

_CHANGES = {
    "predicate": (_BASE, _index("(tenant_id, id) WHERE status IN ('open')")),
    "predicate-gone": (_BASE, _index("(tenant_id, id)")),
    "predicate-through-the-table-name": (
        _QUALIFIED,
        _index("(tenant_id, id) WHERE jsonb_path_exists(orders.data, '$.a ? (@ == 2)')"),
    ),
    "columns": (_index("(tenant_id)"), _index("(tenant_id, status)")),
    "column-order": (_index("(tenant_id, id)"), _index("(id, tenant_id)")),
    "direction": (_index("(tenant_id, id)"), _index("(tenant_id, id DESC)")),
    "nulls": (_index("(status)"), _index("(status NULLS FIRST)")),
    "unique": (_index("(tenant_id)"), _index("(tenant_id)", "UNIQUE ")),
    "method": (_index("(status)"), _index("USING hash (status)")),
    "expression": (_index("(LOWER(status))"), _index("(UPPER(orders.status))")),
    "opclass": (_index("(status)"), _index("(status varchar_pattern_ops)")),
    "include": (_index("(tenant_id)"), _index("(tenant_id) INCLUDE (status)")),
}


@pytest.mark.parametrize(
    "statement",
    sorted({side for change in _CHANGES.values() for side in change}),
)
def test_a_deployed_declaration_reads_clean(world, statement):
    """No false drift from the server's own spelling of what was declared."""
    _deploy(world, statement)
    model = _model(statement)

    assert world.live(model).uncompared_indexes == {}
    assert world.plan(model) == ([], [], [])


@pytest.mark.parametrize("change", _CHANGES)
def test_a_changed_index_is_planned_applied_and_rolled_back(world, monkeypatch, change):
    earlier, declared = _CHANGES[change]
    _deploy(world, declared)
    wanted = world.indexes()
    world.sql(f"DROP INDEX {_IDX}")
    _deploy(world, earlier)
    before = world.indexes()
    assert wanted != before

    operations, refusals, _ = world.plan(_model(declared))
    assert refusals == []
    assert [op.kind for op in operations] == ["reshape_index", "swap_index"]

    world.apply(monkeypatch, _model(declared))
    assert world.indexes() == wanted
    assert world.plan(_model(declared)) == ([], [], [])

    world.rollback(monkeypatch)
    # The earlier index again. Its text may differ by where a second parse puts
    # a cast, so the comparison the gates make is the one asked.
    assert world.indexes() != wanted
    assert world.plan(_model(earlier)) == ([], [], [])


def test_the_probe_leaves_nothing_in_front_of_the_real_table(world, monkeypatch):
    _deploy(world, _BASE)
    connection = world.create_connection_instance()
    connection.begin()
    try:
        monkeypatch.setattr(world, "create_connection_instance", lambda: connection)
        world.live(_model(_BASE))
        rows = connection.query(
            "SELECT count(*) AS n FROM pg_class WHERE relnamespace = pg_my_temp_schema()",
            (),
        )
        assert rows[0]["n"] == 0
    finally:
        connection.rollback()


def test_a_renamed_column_is_renamed_inside_its_index(world, monkeypatch):
    """The rename alone is no index drift; a predicate that also changed is,
    and its reverse runs while the column still has the new name."""
    _deploy(world, _BASE)
    before = world.indexes()
    renamed = {"status": "state", "renamed_from": {"state": "status"}}
    same = _model(_BASE.replace("status", "state"), **renamed)

    operations, refusals, _ = world.plan(same)
    assert refusals == []
    assert [op.kind for op in operations] == ["rename_column"]

    changed = _model(_index("(tenant_id, id) WHERE state = 'open'"), **renamed)
    operations, refusals, _ = world.plan(changed)
    assert refusals == []
    assert [op.kind for op in operations] == [
        "rename_column",
        "reshape_index",
        "swap_index",
    ]
    world.apply(monkeypatch, changed)
    assert world.plan(changed) == ([], [], [])
    world.rollback(monkeypatch)
    assert world.indexes().keys() == before.keys()
    # The same index; the cast sits where a second parse puts it.
    assert world.plan(_model(_BASE)) == ([], [], [])


def test_a_declaration_the_server_refuses_is_not_clean(world):
    _deploy(world, _BASE)
    model = _model(_index("(tenant_id) WHERE no_such_function(id)"))

    operations, refusals, _ = world.plan(model)

    assert operations == []
    assert len(refusals) == 1
    assert _IDX in refusals[0] and "no_such_function" in refusals[0]


_NORM = (
    "CREATE OR REPLACE FUNCTION norm_it(t text) RETURNS text "
    "LANGUAGE sql IMMUTABLE AS $$ SELECT lower(t) $$"
)


def _waits(notices: list[str]) -> bool:
    return len(notices) == 1 and _IDX in notices[0] and "plan again" in notices[0]


def test_a_function_declared_on_a_new_table_does_not_block_its_own_plan(world):
    """The table's migration creates the function, so no statement of the plan
    shows it. Refused, the plan could never bring what the index waits for."""
    _deploy(world, _index("(status)"))
    model = _model(_index("(norm_it(status))"))
    brand_new = {**_model(_NORM), "name": "BrandNew", "table": "brand_new"}

    operations, refusals, notices = world.plan(model, brand_new)
    assert [op.kind for op in operations] == ["create_table"]
    assert refusals == [] and _waits(notices)

    # What that migration does.
    world.sql(
        "CREATE TABLE brand_new (id bigserial PRIMARY KEY, tenant_id bigint, "
        "status varchar(20), data jsonb)"
    )
    world.sql(_NORM)
    operations, refusals, notices = world.plan(model, brand_new)
    assert (refusals, notices) == ([], [])
    assert [op.kind for op in operations] == ["reshape_index", "swap_index"]


def test_an_index_on_a_type_the_same_plan_gives_does_not_block_it(world, monkeypatch):
    world.sql("ALTER TABLE orders ADD COLUMN qty integer")
    _deploy(world, _index("(qty)"))
    model = _model(_index("(qty int8_ops)"))
    model["fields"]["qty"] = {"type": "big_integer", "params": {"nullable": True}}

    operations, refusals, notices = world.plan(model)
    assert [op.kind for op in operations] == ["widen_column"]
    assert refusals == [] and _waits(notices)

    world.apply(monkeypatch, model)
    assert world.plan(model) == ([], [], [])


def test_a_renamed_columns_old_name_declared_again_is_one_plan(world, monkeypatch):
    """``status`` becomes ``state`` and a new ``status`` takes the name. The
    live index and CHECK follow the old column; the declared ones are on the
    new one, which the plan has to add before it builds on it."""
    _deploy(world, _index("(tenant_id, status)"))
    world.sql(
        "ALTER TABLE orders ADD CONSTRAINT orders_open_check CHECK (status <> 'gone')"
    )
    before = world.indexes()
    check = "ALTER TABLE orders ADD CONSTRAINT orders_open_check CHECK (status <> 'gone')"
    model = _model(_index("(tenant_id, status)"), check, renamed_from={"state": "status"})
    model["fields"]["state"] = model["fields"]["status"]
    # Another shape than the old column: comparing the two would alter it.
    model["fields"]["status"] = {"type": "text", "params": {"nullable": True}}

    operations, refusals, notices = world.plan(model)
    assert (refusals, notices) == ([], [])
    assert [(op.kind, op.key) for op in operations] == [
        ("rename_column", "orders.state"),
        ("add_column", "orders.status"),
        ("reshape_index", f"orders:{_IDX}:reshape"),
        ("replace_check", "orders:orders_open_check"),
        ("swap_index", f"orders:{_IDX}:swap"),
        ("validate_check", "orders:orders_open_check:validate"),
    ]

    world.apply(monkeypatch, model)
    assert world.plan(model) == ([], [], [])
    assert world.sql("SELECT state, status FROM orders ORDER BY id") == [
        ("open", None),
        ("held", None),
    ]

    # The new column's values go with it, so its reverse needs the flag.
    world.rollback(monkeypatch, force=True)
    assert world.indexes() == before
    assert world.plan(_model(_index("(tenant_id, status)"), check)) == ([], [], [])
    assert world.sql("SELECT status FROM orders ORDER BY id") == [("open",), ("held",)]


def test_what_no_operation_makes_buildable_is_refused_once_the_plan_is_in(
    world, monkeypatch
):
    """Waiting is not passing: the plan's own work goes in, and the index that
    still cannot be built is then refused."""
    _deploy(world, _BASE)
    model = _model(_index("(tenant_id) WHERE no_such_function(id)"))
    model["fields"]["note"] = {"type": "text", "params": {"nullable": True}}

    operations, refusals, notices = world.plan(model)
    assert [op.kind for op in operations] == ["add_column"]
    assert refusals == [] and _waits(notices)

    world.apply(monkeypatch, model)
    operations, refusals, notices = world.plan(model)
    assert (operations, notices) == ([], [])
    assert len(refusals) == 1 and "no_such_function" in refusals[0]
