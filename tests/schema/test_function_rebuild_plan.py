"""``schema:plan`` over functions ``CREATE OR REPLACE`` cannot change.

Two lanes of 2026-12-25 added a column to a ``RETURNS TABLE`` ledger function.
The plan said ``CREATE OR REPLACE``, which Postgres refuses, did not see the
wrapper function at all, and both were dropped and created by hand. What the
server does with these plans is ``test_function_rebuild_postgres.py``.
"""

from __future__ import annotations

from dataclasses import replace

import pytest

from cara.exceptions import SchemaPlanRefused
from cara.schema import (
    ADDITIVE,
    LOCKING,
    DeclaredFunction,
    LiveSchema,
    Operation,
    changed_routines,
    plan,
    sort_operations,
)
from cara.schema.Dependant import Dependant
from cara.schema.EntryStatements import (
    locks_table,
    runs_concurrently,
    statement_end,
)
from cara.schema.FunctionRebuild import declared_arguments


def _statement(name: str, arguments: str = "", body: str = "SELECT 1") -> str:
    return (
        f"CREATE OR REPLACE FUNCTION {name}({arguments}) RETURNS integer "
        f"AS $$ {body} $$ LANGUAGE sql"
    )


def _model(*entries: tuple[str, str], table: str = "ledger") -> dict:
    return {
        "name": table,
        "table": table,
        "has_fields_method": True,
        "fields": {"id": {"type": "big_increments", "params": {}}},
        "indexes": [{"name": name, "up": up} for name, up in entries],
    }


def _overload(arguments: str, shape: str, *dependants: Dependant, kind="f") -> dict:
    return {
        "source": "",
        "language": "sql",
        "kind": kind,
        "arguments": arguments,
        "definition": f"CREATE OR REPLACE FUNCTION public.x({shape}",
        "dependants": dependants,
    }


def _live(functions: dict, declared: dict | None = None, **extra) -> LiveSchema:
    return LiveSchema(
        tables={"ledger": {"id": {"data_type": "bigint", "is_nullable": False}}},
        checks={},
        indexes={},
        constraint_indexes={},
        functions=set(functions),
        function_definitions=functions,
        declared_function_definitions=declared or {},
        **extra,
    )


def _declared(name, arguments, shape, **flags) -> DeclaredFunction:
    return DeclaredFunction(
        name, f"CREATE OR REPLACE FUNCTION ({shape}", arguments, **flags
    )


_VIEW = Dependant(
    "view",
    "stock_v",
    None,
    "view stock_v",
    "DROP VIEW IF EXISTS public.stock_v",
    "CREATE VIEW public.stock_v AS SELECT 1",
    "public.stock_v",
)
_INDEX = Dependant("other", "ledger_f_idx", "ledger", "index ledger_f_idx")


def test_a_replaceable_change_still_replaces():
    up = _statement("f")
    live = _live(
        {"f": [_overload("", "old")]}, {up: _declared("f", "", "new", replaces=True)}
    )

    (operation,) = changed_routines(_model(("f", up)), "ledger", live)

    assert operation.kind == "replace_routine"
    assert operation.forward_sql == up
    assert operation.safety == ADDITIVE


def test_a_change_the_server_will_not_replace_drops_dependants_and_makes_them_again():
    up = _statement("f")
    live = _live(
        {"f": [_overload("", "old", _VIEW)]},
        {up: _declared("f", "", "new", replaces=False)},
    )

    (operation,) = changed_routines(_model(("f", up)), "ledger", live)

    assert operation.kind == "recreate_routine"
    assert operation.safety == LOCKING  # the view is locked
    steps = [
        _VIEW.drop_sql,
        'DROP ROUTINE IF EXISTS "f"()',
        up,
        _VIEW.create_sql,
    ]
    places = [operation.forward_sql.index(step) for step in steps]
    assert places == sorted(places)
    back = [
        _VIEW.drop_sql,
        'DROP ROUTINE IF EXISTS "f"()',
        "FUNCTION public.x(old",
        _VIEW.create_sql,
    ]
    places = [operation.reverse_sql.index(step) for step in back]
    assert places == sorted(places)
    assert "view stock_v" in " ".join(operation.notes)


def test_a_reverse_that_cannot_replace_is_a_rebuild_while_the_forward_is_not():
    """A default may be ADDED in place and not taken away again."""
    up = _statement("f", "a integer DEFAULT 1")
    live = _live(
        {"f": [_overload("integer", "old", _VIEW)]},
        {up: _declared("f", "integer", "new", replaces=True, restores=False)},
    )

    (operation,) = changed_routines(_model(("f", up)), "ledger", live)

    assert operation.kind == "replace_routine"
    assert operation.forward_sql == up
    assert 'DROP ROUTINE IF EXISTS "f"(integer)' in operation.reverse_sql
    assert _VIEW.create_sql in operation.reverse_sql


def test_other_argument_types_take_the_old_overload_away():
    up = _statement("f", "a integer")
    live = _live(
        {"f": [_overload("bigint", "old")]}, {up: _declared("f", "integer", "new")}
    )

    operations, refusals, notices = plan([_model(("f", up))], live)

    assert (refusals, notices) == ([], [])
    (operation,) = operations  # the old overload is not dropped a second time
    assert operation.kind == "recreate_routine"
    assert operation.safety == ADDITIVE  # no table and no view is locked
    assert 'DROP ROUTINE IF EXISTS "f"(bigint)' in operation.forward_sql
    assert 'DROP ROUTINE IF EXISTS "f"(integer)' in operation.reverse_sql


def test_two_declared_overloads_live_side_by_side():
    one, two = _statement("f", "a bigint"), _statement("f", "a integer")
    declared = {
        one: _declared("f", "bigint", "one"),
        two: _declared("f", "integer", "two"),
    }
    models = [_model(("one", one), ("two", two))]

    both = {"f": [_overload("bigint", "one"), _overload("integer", "two")]}
    both["f"][0]["definition"] = "CREATE OR REPLACE FUNCTION public.f(one"
    both["f"][1]["definition"] = "CREATE OR REPLACE FUNCTION public.f(two"
    assert plan(models, _live(both, declared)) == ([], [], [])

    # The name is there, the second overload is not.
    (operation,), _, _ = plan(models, _live({"f": both["f"][:1]}, declared))
    assert operation.key == "ledger:two:definition"
    assert "DROP" not in operation.forward_sql
    assert operation.reverse_sql == 'DROP ROUTINE IF EXISTS "f"(integer)'
    # The one that is there is as declared, so nothing says it differs.
    assert "different definition" not in operation.reason


def test_a_dependant_that_holds_data_is_refused_by_name():
    up = _statement("f")
    live = _live(
        {"f": [_overload("", "old", _INDEX)]},
        {up: _declared("f", "", "new", replaces=False)},
    )

    with pytest.raises(SchemaPlanRefused, match="index ledger_f_idx"):
        changed_routines(_model(("f", up)), "ledger", live)
    operations, refusals, _ = plan([_model(("f", up))], live)
    assert operations == []
    assert len(refusals) == 1


def test_the_recreate_absorbs_the_create_of_a_missing_half():
    """The entry's trigger is gone and its function cannot be replaced: the
    create alone would be refused on the function."""
    up = _statement("f") + (
        "; CREATE TRIGGER guard BEFORE INSERT ON ledger FOR EACH ROW EXECUTE FUNCTION f()"
    )
    live = _live(
        {"f": [_overload("", "old")]},
        {_statement("f"): _declared("f", "", "new", replaces=False)},
    )

    (operation,), _, _ = plan([_model(("guard", up))], live)

    assert operation.kind == "recreate_routine"
    assert operation.safety == LOCKING  # the trigger's own lock
    assert "guard" in " ".join(operation.notes)
    _in_order(
        operation.reverse_sql,
        'DROP TRIGGER IF EXISTS "guard" ON "ledger"',
        'DROP ROUTINE IF EXISTS "f"()',
        "FUNCTION public.x(old",
    )


def _in_order(sql: str, *steps: str) -> None:
    places = [sql.index(step) for step in steps]
    assert places == sorted(places)


def test_the_reverse_drops_each_missing_object_the_last_created_first():
    """A function f's header calls goes after f, an index that calls f before it."""
    helper, f = _statement("helper"), _statement("f", "a integer DEFAULT helper()")
    up = f"{helper}; {f}; CREATE UNIQUE INDEX ledger_u ON ledger (f(id))"
    live = _live(
        {"f": [_overload("integer", "old")]},
        {
            helper: _declared("helper", "", "helper"),
            f: _declared("f", "integer", "new", replaces=False),
        },
    )

    (operation,), _, _ = plan([_model(("f", up))], live)

    _in_order(
        operation.reverse_sql,
        "DROP INDEX IF EXISTS ledger_u",
        'DROP ROUTINE IF EXISTS "f"(integer)',
        'DROP ROUTINE IF EXISTS "helper"()',
        "FUNCTION public.x(old",
    )
    assert operation.safety == LOCKING  # the index build's own lock


def test_a_create_beside_a_live_half_is_undone_without_that_half():
    """The entry's own ``down`` drops the live column and its values."""
    entry = {
        "name": "search",
        "up": "ALTER TABLE ledger ADD COLUMN IF NOT EXISTS search tsvector; "
        "CREATE INDEX IF NOT EXISTS ledger_search ON ledger (search)",
        "down": "DROP INDEX ledger_search; ALTER TABLE ledger DROP COLUMN search",
    }
    model = {**_model(), "indexes": [entry]}
    live = _live({})

    (whole,) = [o for o in plan([model], live)[0] if o.kind == "create_index"]
    assert whole.reverse_sql == entry["down"]

    live.tables["ledger"]["search"] = {"data_type": "tsvector", "is_nullable": True}
    (half,) = [o for o in plan([model], live)[0] if o.kind == "create_index"]
    assert half.reverse_sql == "DROP INDEX IF EXISTS ledger_search"


def test_what_the_entry_says_after_its_function_has_the_last_word():
    """The kept grants and comment come back before the entry's own REVOKE."""
    f = _statement("f")
    up = f"{f}; REVOKE ALL ON FUNCTION f() FROM PUBLIC"
    live = _live(
        {"f": [_overload("", "old", _VIEW)]},
        {f: _declared("f", "", "new", replaces=False)},
    )

    (operation,) = changed_routines(_model(("f", up)), "ledger", live)

    _in_order(operation.forward_sql, f, _VIEW.create_sql, "EXECUTE format('GRANT")
    assert operation.forward_sql.endswith("REVOKE ALL ON FUNCTION f() FROM PUBLIC")


@pytest.mark.parametrize(
    "statement",
    [
        "CREATE FUNCTION f() RETURNS text LANGUAGE sql AS $b$ SELECT ';' ; $b$ STABLE",
        "CREATE FUNCTION f(a text DEFAULT ';') RETURNS text AS 'SELECT 1;' LANGUAGE sql",
        "CREATE FUNCTION f() RETURNS text /* ; */ LANGUAGE sql -- one ; two\n"
        "BEGIN ATOMIC SELECT CASE WHEN true THEN 1 END; SELECT 2; END",
        "DO $do$ BEGIN CREATE FUNCTION f() RETURNS int AS $$ SELECT 1; $$ "
        "LANGUAGE sql; END $do$",
    ],
)
def test_a_statement_ends_at_its_own_semicolon(statement):
    sql = f"SELECT 1; {statement}; SELECT 2; END"

    position = sql.index("CREATE")
    assert sql[: statement_end(sql, position)] == f"SELECT 1; {statement}"
    assert statement_end(statement, statement.index("CREATE")) == len(statement)


def test_an_undeclared_function_is_dropped_and_comes_back_from_its_definition():
    live = _live({"gone": [_overload("bigint", "old")]})

    (operation,), refusals, notices = plan([_model()], live)

    assert (refusals, notices) == ([], [])
    assert operation.kind == "drop_function"
    assert operation.safety == LOCKING
    assert operation.table == "gone"
    assert operation.forward_sql == 'DROP ROUTINE IF EXISTS "gone"(bigint)'
    assert operation.reverse_sql == "CREATE OR REPLACE FUNCTION public.x(old"


def test_an_undeclared_function_something_still_uses_is_only_reported():
    live = _live({"gone": [_overload("", "old", _VIEW)]})

    operations, _, notices = plan([_model()], live)

    assert operations == []
    assert "view stock_v still uses it" in notices[0]


def test_what_no_model_could_declare_or_read_is_left_alone():
    live = _live(
        {
            "a_procedure": [_overload("", "old", kind="p")],
            "qualified": [_overload("", "old")],
            "unspelled": [_overload("bigint", "old")],
        },
        {_statement("unspelled"): DeclaredFunction("unspelled")},
    )
    entries = (
        ("qualified", 'CREATE FUNCTION "public".qualified() RETURNS integer LANGUAGE c'),
        ("unspelled", _statement("unspelled")),
    )

    operations, _, notices = plan([_model(*entries)], live)

    assert [o.kind for o in operations if o.kind == "drop_function"] == []
    assert notices == []


def _operation(kind, key, forward, reverse=None, safety=ADDITIVE, table="ledger"):
    return Operation(kind, table, key, forward, reverse, safety, "test")


def test_a_function_comes_before_the_one_that_reads_it():
    """``stock_ledger`` sorts before ``stock_ledger_all`` and selects from it,
    and the one it needs may be of a heavier class."""
    wrapper = _operation(
        "create_index",
        "ledger:stock_ledger",
        _statement("stock_ledger", body="SELECT * FROM stock_ledger_all()"),
    )
    inner = _operation(
        "recreate_routine",
        "ledger:stock_ledger_all:definition",
        _statement("stock_ledger_all"),
        safety=LOCKING,
    )
    column = _operation("add_column", "ledger.a", 'ALTER TABLE "ledger" ADD COLUMN a int')

    assert sort_operations([wrapper, inner, column]) == [column, inner, wrapper]


def test_undeclared_functions_leave_last_the_caller_first():
    inner = _operation(
        "drop_function",
        "function:stock_all()",
        'DROP ROUTINE IF EXISTS "stock_all"()',
        _statement("stock_all"),
        LOCKING,
        "stock_all",
    )
    wrapper = _operation(
        "drop_function",
        "function:stock_one()",
        'DROP ROUTINE IF EXISTS "stock_one"()',
        _statement("stock_one", body="SELECT * FROM stock_all()"),
        LOCKING,
        "stock_one",
    )
    check = _operation("drop_check", "ledger:c", "DROP", safety="destructive")

    assert sort_operations([inner, wrapper, check]) == [check, wrapper, inner]


def test_two_functions_that_call_each_other_keep_their_order():
    a = _operation("create_index", "ledger:a", _statement("a", body="SELECT b()"))
    b = _operation("create_index", "ledger:b", _statement("b", body="SELECT a()"))

    assert sort_operations([b, a]) == [a, b]


# ── how the entry's statement runs ────────────────────────────────────────


_GUARD = (
    "CREATE OR REPLACE TRIGGER guard BEFORE UPDATE ON ledger FOR EACH ROW "
    "EXECUTE FUNCTION g()"
)


@pytest.mark.parametrize("replaces", [True, False])
def test_an_entry_that_makes_its_trigger_again_locks_the_table(replaces):
    """Nothing of the entry is missing and its trigger runs another function, so only the
    text says that the table is locked. Called additive, the deploy's gate on a hot table
    was never asked."""
    up = f"{_statement('f')}; {_GUARD}"
    live = _live(
        {"f": [_overload("", "old")]},
        {_statement("f"): _declared("f", "", "new", replaces=replaces)},
        triggers={"ledger": {"guard"}},
    )

    (operation,) = changed_routines(_model(("f", up)), "ledger", live)

    assert operation.kind == ("replace_routine" if replaces else "recreate_routine")
    assert operation.safety == LOCKING


@pytest.mark.parametrize(
    "body",
    [
        "SELECT 1 /* never runs concurrently */",
        "SELECT 'CREATE INDEX CONCURRENTLY; ALTER TABLE ledger; CREATE TRIGGER t'",
    ],
)
def test_what_a_function_s_body_says_is_not_how_its_statement_runs(body):
    alone = _statement("f", body=body)
    guarded = f"{alone}; {_GUARD}"

    (created,), _, _ = plan([_model(("f", alone))], _live({}))
    assert (created.safety, created.transactional) == (ADDITIVE, True)
    (created,), _, _ = plan([_model(("f", guarded))], _live({}))
    assert (created.safety, created.transactional) == (LOCKING, True)
    assert not runs_concurrently(guarded)


@pytest.mark.parametrize(
    ("statement", "concurrent", "locks"),
    [
        ("CREATE INDEX CONCURRENTLY a ON ledger (id)", True, False),
        ("-- why it is there\nCREATE UNIQUE INDEX CONCURRENTLY a ON t (id)", True, False),
        ("DROP INDEX CONCURRENTLY IF EXISTS a", True, False),
        ("REINDEX INDEX CONCURRENTLY a", True, False),
        ("CREATE INDEX a ON ledger (id)", False, True),
        ("DO $$ BEGIN ALTER TABLE ledger ADD CONSTRAINT c CHECK (id > 0); END $$", 0, 1),
        ("CREATE EXTENSION IF NOT EXISTS pg_trgm -- not concurrently", False, False),
    ],
)
def test_how_a_statement_runs_is_read_off_the_statement(statement, concurrent, locks):
    assert runs_concurrently(statement) is bool(concurrent)
    assert locks_table(statement) is bool(locks)


@pytest.mark.parametrize("shape", ["old", "new"])
def test_a_function_that_cannot_be_built_yet_is_refused_by_name(shape):
    """It returns the row of a table this same plan creates, so it is not the live one,
    whatever the bodies say. The plan said nothing, or a CREATE OR REPLACE the server
    refuses in the apply."""
    up = _statement("f")
    live = _live(
        {
            "f": [
                {**_overload("", "old"), "source": " SELECT 1 " if shape == "old" else ""}
            ]
        },
        {up: DeclaredFunction("f", unbuildable='type "brand_new" does not exist')},
    )

    operations, refusals, _ = plan([_model(("f", up))], live)

    assert operations == []
    (refusal,) = refusals
    assert "function f()" in refusal and '"brand_new" does not exist' in refusal

    # Nothing of the name is there: the plan creates the table, then the function.
    (created,), refusals, _ = plan(
        [_model(("f", up))], replace(live, function_definitions={}, functions=set())
    )
    assert (created.kind, refusals) == ("create_index", [])


def test_a_new_overload_over_a_table_of_the_same_plan_is_created_after_it():
    """The live ``f(integer)`` is the model's own, so ``f(brand_new)`` takes nobody's
    place. The plan was refused, and said the live function differs."""
    one = _statement("f", "a integer")
    two = _statement("f", "a brand_new, b numeric(10, 2) DEFAULT round(1.5, 1), c text")
    live = _live(
        {"f": [_overload("integer", "one")]},
        {
            one: _declared("f", "integer", "one"),
            two: DeclaredFunction("f", unbuildable='type "brand_new" does not exist'),
        },
    )

    operations, refusals, _ = plan(
        [_model(("one", one), ("two", two)), _model(table="brand_new")], live
    )

    assert refusals == []
    table, function = operations
    assert (table.kind, table.table) == ("create_table", "brand_new")
    assert (function.key, function.forward_sql) == ("ledger:two:definition", two)
    # By its arguments: a DROP by name alone is ambiguous beside the other one.
    assert function.reverse_sql == (
        'DROP ROUTINE IF EXISTS "f"(a brand_new, b numeric(10, 2), c text)'
    )
    assert "different definition" not in function.reason


def test_an_overload_nobody_declares_still_stops_it():
    one, two = _statement("f", "a integer"), _statement("f", "a brand_new")
    live = _live(
        {"f": [_overload("integer", "one"), _overload("bigint", "old")]},
        {
            one: _declared("f", "integer", "one"),
            two: DeclaredFunction("f", unbuildable='type "brand_new" does not exist'),
        },
    )

    _, (refusal,), _ = plan([_model(("one", one), ("two", two))], live)

    assert "f(bigint)" in refusal and "f(integer)" not in refusal


@pytest.mark.parametrize(
    ("declared", "read"),
    [
        ("", ""),
        ("a integer", "a integer"),
        ("a integer = 1, b text := 'x, (y', c date", "a integer, b text, c date"),
        ("a text -- why, and (how\n, VARIADIC b text[] DEFAULT ARRAY['a', 'b']",
         "a text, VARIADIC b text[]"),
        ('"default" varchar(20) /* one, two */, b int', '"default" varchar(20), b int'),
    ],
)  # fmt: skip
def test_the_arguments_a_drop_reads(declared, read):
    assert declared_arguments(_statement("f", declared)) == read
