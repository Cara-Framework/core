"""The planner must be able to LAND every shape ``schema:check`` verifies.

Two blind spots kept a deployed database from ever converging on its models:

* ``field.check(...)`` declarations were reported by ``schema:check`` and
  silently omitted by the planner — 115 missing CHECK constraints on one real
  database, with no derivable path to close them.
* A blueprint ``field.unique(...)`` is a CONSTRAINT from zero, but evolve
  built a bare ``CREATE UNIQUE INDEX CONCURRENTLY`` and stopped — and
  ``schema:check`` exempts only constraint-BACKED indexes, so every unique
  the planner itself created came back as an orphan on the next check,
  forever.
"""

from __future__ import annotations

import pytest

from cara.schema import LiveSchema, plan


def _model(table="product", **extra):
    return {
        "table": table,
        "has_fields_method": True,
        "fields": {"id": {"type": "big_increments", "params": {}}},
        "indexes": [],
        **extra,
    }


def _live(table="product", *, checks=(), indexes=(), constraints=()):
    return LiveSchema(
        tables={
            table: {
                "id": {"data_type": "bigint", "is_nullable": False, "max_length": None},
            }
        },
        checks={table: set(checks)},
        indexes={table: set(indexes)},
        constraint_indexes={},
        constraints={table: set(constraints)},
        relation_kinds={table: "BASE TABLE"},
    )


def test_a_declared_check_lands_as_not_valid_then_validate():
    model = _model(checks=[{"expression": "price >= 0", "name": "product_price_check"}])

    operations, refusals, _ = plan([model], _live())

    assert refusals == []
    kinds = [(op.kind, op.key) for op in operations]
    assert ("add_check", "product:product_price_check") in kinds
    assert ("validate_check", "product:product_price_check:validate") in kinds
    add = next(op for op in operations if op.kind == "add_check")
    validate = next(op for op in operations if op.kind == "validate_check")
    assert "NOT VALID" in add.forward_sql
    assert add.reverse_sql is not None
    assert validate.preflight_sql is not None
    assert "NOT (price >= 0)" in validate.preflight_sql
    assert operations.index(add) < operations.index(validate)


def test_an_unnamed_check_derives_the_generator_name():
    """The auto-name must equal what the Blueprint writes into a from-zero
    migration — two names for one declaration would mean permanent drift."""
    model = _model(checks=[{"expression": "current_price >= 0", "name": None}])

    operations, _, _ = plan([model], _live())

    assert any(op.key == "product:product_current_price_0_check" for op in operations)


def test_a_present_check_is_not_replanned():
    model = _model(checks=[{"expression": "price >= 0", "name": "product_price_check"}])

    operations, _, _ = plan([model], _live(checks=("product_price_check",)))

    assert operations == []


def test_an_undeclared_check_is_a_destructive_drop():
    model = _model()

    operations, _, _ = plan([model], _live(checks=("product_legacy_check",)))

    assert [op.kind for op in operations] == ["drop_check"]
    assert operations[0].safety == "destructive"


def test_a_check_created_by_named_ddl_is_not_an_orphan():
    model = _model(
        indexes=[
            {
                "name": "product_audit_check",
                "up": (
                    "ALTER TABLE product ADD CONSTRAINT product_audit_check "
                    "CHECK (price >= 0)"
                ),
                "down": "ALTER TABLE product DROP CONSTRAINT product_audit_check",
            }
        ]
    )

    operations, _, _ = plan([model], _live(checks=("product_audit_check",)))

    assert operations == []


def _named(up, name="product_audit_check"):
    return _model(indexes=[{"name": name, "up": up, "down": f"-- undo {name}"}])


def _landed(model, live=None):
    operations, refusals, _ = plan([model], live or _live())
    assert refusals == []
    return operations


def test_a_named_ddl_check_lands_the_way_a_field_check_does():
    """Run as declared it scanned the table under its lock, ahead of the fill of a
    nullable column it reads, and the plan never said which rows would refuse it."""
    add, validate = _landed(
        _named(
            "ALTER TABLE product ADD CONSTRAINT product_audit_check "
            "CHECK (price >= 0 OR note = ')')"
        )
    )

    assert (add.kind, validate.kind) == ("add_check", "validate_check")
    assert add.forward_sql == (
        'ALTER TABLE "product" ADD CONSTRAINT product_audit_check '
        "CHECK (price >= 0 OR note = ')') NOT VALID"
    )
    assert "DROP CONSTRAINT IF EXISTS" in add.reverse_sql
    assert validate.preflight_sql == (
        "SELECT 1 FROM \"product\" WHERE NOT (price >= 0 OR note = ')') LIMIT 1"
    )
    assert "product_audit_check" in validate.preflight_failure


def test_only_the_missing_checks_of_an_entry_are_attached():
    """A ``DO`` block guards two CHECKs under one label; one is there."""
    model = _named(
        "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = "
        "'product_low_check') THEN ALTER TABLE product ADD CONSTRAINT "
        "product_low_check CHECK (low > 0); END IF; IF NOT EXISTS (SELECT 1 FROM "
        "pg_constraint WHERE conname = 'product_high_check') THEN ALTER TABLE "
        "product ADD CONSTRAINT product_high_check CHECK (high > 0); END IF; END $$",
        name="product_bounds_checks",
    )

    operations = _landed(
        model, _live(checks=("product_low_check",), constraints=("product_low_check",))
    )

    assert [op.key for op in operations] == [
        "product:product_high_check",
        "product:product_high_check:validate",
    ]


def test_a_check_declared_beside_something_else_still_asks_the_rows():
    """The entry runs as one statement, so its CHECK is asked for before it runs."""
    model = _named(
        "CREATE INDEX product_weight_idx ON product (weight); "
        "ALTER TABLE product ADD CONSTRAINT product_size_check CHECK (weight > 0)"
    )

    [entry] = _landed(model)

    assert entry.kind == "create_index"
    assert entry.preflight_sql == (
        'SELECT 1 FROM "product" WHERE NOT (weight > 0) LIMIT 1'
    )
    assert "product_size_check" in entry.preflight_failure


@pytest.mark.parametrize(
    "said",
    [
        "ALTER TABLE product ADD CONSTRAINT product_audit_check CHECK (price > 0), "
        "ALTER COLUMN price SET DEFAULT 5",
        "ALTER TABLE product ADD CONSTRAINT product_audit_check CHECK (price > 0) "
        "NO INHERIT",
        "ALTER TABLE product DROP CONSTRAINT IF EXISTS product_old_check, "
        "ADD CONSTRAINT product_audit_check CHECK (price > 0)",
        "UPDATE product SET price = 1 WHERE price <= 0; "
        "ALTER TABLE product ADD CONSTRAINT product_audit_check CHECK (price > 0)",
        "ALTER TABLE offer ADD CONSTRAINT product_audit_check CHECK (price > 0)",
        "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = "
        "'product_audit_check') THEN ALTER TABLE product ADD CONSTRAINT "
        "product_audit_check CHECK (price > 0); ALTER TABLE product ALTER COLUMN "
        "price SET DEFAULT 5; END IF; END $$",
    ],
)
def test_an_entry_that_says_anything_else_runs_as_it_is_written(said):
    """Its CHECK attached alone left the rest out of the plan, and with the CHECK there
    no later plan ever mentioned it."""
    [entry] = _landed(_named(said))

    assert (entry.kind, entry.forward_sql) == ("create_index", said)
    assert "NOT (price > 0)" in entry.preflight_sql


@pytest.mark.parametrize(
    "said",
    [
        'alter table "product" add constraint product_audit_check check (price > 0);',
        "ALTER TABLE product -- a price is never zero\n"
        "ADD CONSTRAINT product_audit_check CHECK (price > 0) NOT VALID",
    ],
)
def test_an_entry_of_one_check_is_read_however_it_is_spelled(said):
    assert [op.kind for op in _landed(_named(said))] == ["add_check", "validate_check"]


def test_a_blueprint_unique_builds_the_index_and_adopts_it():
    model = _model(
        composite_uniques=[{"columns": ["id", "tenant_id"], "name": None}],
    )

    operations, _, _ = plan([model], _live())

    kinds = [op.kind for op in operations]
    assert "create_index" in kinds and "add_unique_constraint" in kinds
    create = next(op for op in operations if op.kind == "create_index")
    adopt = next(op for op in operations if op.kind == "add_unique_constraint")
    assert "UNIQUE INDEX CONCURRENTLY" in create.forward_sql
    assert "UNIQUE USING INDEX product_id_tenant_id_unique" in adopt.forward_sql
    # The CONCURRENTLY build must have finished before the adopt runs.
    assert operations.index(create) < operations.index(adopt)


def test_a_bare_unique_index_is_adopted_not_recreated_and_not_orphaned():
    """The exact state my first evolve apply left behind: the declared unique
    exists only as a bare index. One adopt, no rebuild, no orphan drop."""
    model = _model(
        composite_uniques=[{"columns": ["id", "tenant_id"], "name": None}],
    )

    operations, _, _ = plan([model], _live(indexes=("product_id_tenant_id_unique",)))

    assert [op.kind for op in operations] == ["add_unique_constraint"]


def _live_with_column(table, column, data_type, max_length):
    live = _live(table)
    live.tables[table][column] = {
        "data_type": data_type,
        "is_nullable": False,
        "max_length": max_length,
    }
    return live


def _text_model(column, field_type, **params):
    return _model(
        fields={
            "id": {"type": "big_increments", "params": {}},
            column: {"type": field_type, "params": {"nullable": False, **params}},
        }
    )


def test_a_text_declaration_widens_a_bounded_live_column():
    """The rename gap in the field: ``source_key`` VARCHAR(255) renamed to
    ``source_value`` TEXT arrived with its old bound still on, and the check
    reported it while the planner shrugged."""
    model = _text_model("source_value", "text")

    operations, refusals, _ = plan(
        [model], _live_with_column("product", "source_value", "character varying", 255)
    )

    assert refusals == []
    assert [op.kind for op in operations] == ["widen_column"]
    assert "TYPE TEXT" in operations[0].forward_sql


def test_a_longer_varchar_declaration_widens_the_bound():
    model = _text_model("source_key", "string", length=190)

    operations, refusals, _ = plan(
        [model], _live_with_column("product", "source_key", "character varying", 160)
    )

    assert refusals == []
    assert [op.kind for op in operations] == ["widen_column"]
    assert "VARCHAR(190)" in operations[0].forward_sql


def test_a_narrowing_declaration_stays_the_operators_decision():
    """Mirrors the integer rule: the planner derives nothing lossy —
    ``schema:check`` reports the narrowing, a human resolves it."""
    model = _text_model("sku", "string", length=40)

    operations, refusals, _ = plan(
        [model], _live_with_column("product", "sku", "character varying", 120)
    )

    assert operations == [] and refusals == []


def test_matching_bounds_are_not_replanned():
    model = _text_model("sku", "string", length=120)

    operations, refusals, _ = plan(
        [model], _live_with_column("product", "sku", "character varying", 120)
    )

    assert operations == [] and refusals == []


def test_a_constraint_backed_unique_is_finished_work():
    model = _model(
        composite_uniques=[{"columns": ["id", "tenant_id"], "name": None}],
    )

    operations, _, _ = plan(
        [model],
        _live(
            indexes=("product_id_tenant_id_unique",),
            constraints=("product_id_tenant_id_unique",),
        ),
    )

    assert operations == []


def test_a_check_drops_before_the_column_it_involves():
    """``DROP COLUMN`` removes the CHECKs on that column itself, so a
    ``DROP CONSTRAINT`` sequenced after it fails on a constraint already gone
    and stops the apply partway."""
    live = _live_with_column("product", "legacy_status", "text", None)
    live.checks["product"].add("product_legacy_status_check")

    operations, refusals, _ = plan([_model()], live)

    assert refusals == []
    assert [op.kind for op in operations] == ["drop_check", "drop_column"]
