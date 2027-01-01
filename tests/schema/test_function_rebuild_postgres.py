"""A function whose result or arguments change, on a real Postgres.

The losing case: a ledger function gains a column. ``CREATE OR REPLACE`` is
refused ("cannot change return type of existing function"), its wrapper
selects ``a.*`` from it, and a view, a trigger and another function hang on it.
The plan is derived by the planner, applied by ``schema:apply`` and undone by
``schema:rollback``; the clone test derives and runs it on a ``pg_dump`` copy,
as ``--rehearse`` does.

Needs a scratch and a role that may create schemas, roles and databases::

    api/scripts/test-env.sh --db <label> --role superuser -- \
        ../../api/venv/bin/python -m pytest -q tests/schema/<this file>
"""

from __future__ import annotations

import importlib
import json
import os
import uuid
from contextlib import contextmanager

import psycopg2
import psycopg2.errors
import psycopg2.extras
import pytest

import cara.schema.Scratch as Scratch
from cara.eloquent.connections.PostgresConnection import PostgresConnection
from cara.eloquent.schema.SchemaConnectionManager import SchemaConnectionManager
from cara.schema import as_dict, introspect, plan, plan_id, read_named_ddl

_APPLY = importlib.import_module("cara.commands.core.SchemaApplyCommand")
_ROLLBACK = importlib.import_module("cara.commands.core.SchemaRollbackCommand")

pytestmark = pytest.mark.skipif(
    os.getenv("CARA_RUN_INTEGRATION") != "1"
    or not os.getenv("DB_DATABASE", "").startswith("synk_scratch_"),
    reason="set CARA_RUN_INTEGRATION=1 and DB_DATABASE named synk_scratch_*",
)


def _params(database: str) -> dict:
    return {
        "host": os.getenv("DB_HOST", "127.0.0.1"),
        "port": os.getenv("DB_PORT", "5432"),
        "user": os.getenv("DB_USERNAME") or None,
        "password": os.getenv("DB_PASSWORD") or None,
        "database": database,
    }


class _World:
    """One schema of one database: raw SQL, the ``DB`` facade's calls and what
    ``read_named_ddl`` asks of a Schema."""

    def __init__(self, database: str, schema: str):
        self.database, self.schema = database, schema
        params = _params(database)
        self.connection = psycopg2.connect(
            dbname=params.pop("database"), **{k: v for k, v in params.items() if v}
        )
        self.connection.autocommit = True
        self.query_executor = self
        self.connection_manager = self

    # -- raw
    def sql(self, statement: str) -> list[tuple]:
        with self.connection.cursor() as cursor:
            cursor.execute(statement)
            return cursor.fetchall() if cursor.description else []

    # -- the DB facade
    @contextmanager
    def transaction(self, connection=None):
        self.sql("BEGIN")
        try:
            yield self
        except Exception:
            self.sql("ROLLBACK")
            raise
        self.sql("COMMIT")

    @contextmanager
    def advisory_session(self, key, connection=None):
        yield True

    def statement(self, query, bindings=(), connection=None):
        with self.connection.cursor() as cursor:
            cursor.execute(query, bindings or None)
            return cursor.rowcount

    def select(self, query, bindings=(), connection=None):
        with self.connection.cursor(
            cursor_factory=psycopg2.extras.RealDictCursor
        ) as cursor:
            cursor.execute(query, bindings or None)
            return [dict(row) for row in cursor.fetchall()]

    # -- Schema, its executor and its manager
    def get_schema(self):
        return self.schema

    def get_query_result(self, sql):
        return self.select(sql)

    def create_connection_instance(self):
        params = _params(self.database)
        return PostgresConnection(
            **params,
            full_details={"schema": self.schema, "connection_pooling_enabled": False},
        )

    release = staticmethod(SchemaConnectionManager.release)

    # -- the commands
    def plan(self, model: dict):
        live = read_named_ddl(self, introspect(self, self.schema), [model], self.schema)
        operations, refusals, notices = plan([model], live)
        # Tables these worlds hold beside the model's are not the question.
        return operations, refusals, [n for n in notices if not n.startswith("table")]

    def _command(self, monkeypatch, module, cls, options):
        monkeypatch.setattr(module, "DB", self)
        command = cls.__new__(cls)
        command.application = None
        command.option = options.get
        said: list[str] = []
        for level in ("info", "warning", "error", "success"):
            setattr(command, level, said.append)
        return command, said

    def apply(self, monkeypatch, model: dict, artifact: str | None = None) -> None:
        world = self

        class _Planner:
            def __init__(self, application):
                pass

            def set_parsed_options(self, parsed):
                pass

            def derive(self):
                return world.plan(model)

        monkeypatch.setattr(_APPLY, "SchemaPlanCommand", _Planner)
        command, said = self._command(
            monkeypatch, _APPLY, _APPLY.SchemaApplyCommand, {"plan": artifact}
        )
        assert command.handle() == 0, "\n".join(said)

    def rollback(self, monkeypatch, *, force: bool = False) -> None:
        command, said = self._command(
            monkeypatch, _ROLLBACK, _ROLLBACK.SchemaRollbackCommand, {"force": force}
        )
        assert command.handle() == 0, "\n".join(said)

    def objects(self) -> list[tuple]:
        """Every function, view and trigger as the server spells it, with its
        owner, grants, comment and state."""
        return self.sql(
            "SELECT 'function', p.oid::regprocedure::text, pg_get_functiondef(p.oid), "
            "pg_get_userbyid(p.proowner), (SELECT array_agg(a::text ORDER BY a::text) "
            "FROM unnest(p.proacl) a)::text, "
            "obj_description(p.oid, 'pg_proc') FROM pg_proc p "
            f"WHERE p.pronamespace = '{self.schema}'::regnamespace AND p.prokind = 'f' "
            "UNION ALL SELECT 'view', c.relname, pg_get_viewdef(c.oid) "
            "|| COALESCE(c.reloptions::text, ''), pg_get_userbyid(c.relowner), "
            "(SELECT array_agg(a::text ORDER BY a::text) FROM unnest("
            "COALESCE(c.relacl, acldefault('r', c.relowner))) a)::text, "
            "obj_description(c.oid, 'pg_class') FROM pg_class c "
            f"WHERE c.relnamespace = '{self.schema}'::regnamespace AND c.relkind = 'v' "
            "UNION ALL SELECT 'trigger', t.tgrelid::regclass || '.' || t.tgname, "
            "pg_get_triggerdef(t.oid), t.tgenabled::text, NULL, NULL FROM pg_trigger t "
            "JOIN pg_class c ON c.oid = t.tgrelid WHERE NOT t.tgisinternal "
            f"AND c.relnamespace = '{self.schema}'::regnamespace ORDER BY 1, 2"
        )


@pytest.fixture
def world():
    database = os.environ["DB_DATABASE"]
    schema = f"fn_{uuid.uuid4().hex[:8]}"
    opened = _World(database, schema)
    reader = f"{schema}_reader"
    opened.sql(f'CREATE SCHEMA "{schema}"')
    opened.sql(f'CREATE ROLE "{reader}"')
    opened.sql(f'SET search_path TO "{schema}"')
    # The ledger of these commands, and not the scratch's own.
    opened.sql(
        "CREATE TABLE schema_operation (LIKE public.schema_operation INCLUDING ALL)"
    )
    opened.sql("CREATE TABLE ledger (id bigserial PRIMARY KEY, sku text, qty integer)")
    opened.sql("INSERT INTO ledger (sku, qty) VALUES ('a', 1), ('b', 2)")
    opened.reader = reader
    try:
        yield opened
    finally:
        opened.sql(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        opened.sql(f'DROP ROLE IF EXISTS "{reader}"')
        opened.connection.close()


def _model(*entries: tuple[str, str]) -> dict:
    return {
        "name": "Ledger",
        "table": "ledger",
        "has_fields_method": True,
        "fields": {
            "id": {"type": "big_increments", "params": {}},
            "sku": {"type": "text", "params": {"nullable": True}},
            "qty": {"type": "integer", "params": {"nullable": True}},
        },
        "indexes": [{"name": name, "up": up} for name, up in entries],
    }


def _ledgers(columns: str, select: str) -> list[tuple[str, str]]:
    """The product's pair: the wrapper sorts first and reads the other."""
    return [
        (
            "stock_ledger",
            "CREATE OR REPLACE FUNCTION stock_ledger(p_id bigint) "
            f"RETURNS TABLE ({columns}) AS $$ SELECT a.* FROM stock_ledger_all() a "
            "WHERE a.id = p_id $$ LANGUAGE sql STABLE",
        ),
        (
            "stock_ledger_all",
            f"CREATE OR REPLACE FUNCTION stock_ledger_all() RETURNS TABLE ({columns}) "
            f"AS $$ SELECT {select} FROM ledger e $$ LANGUAGE sql STABLE",
        ),
    ]


_BEFORE = _ledgers("id bigint, sku text", "e.id, e.sku")
_AFTER = _ledgers("id bigint, sku text, qty integer", "e.id, e.sku, e.qty")


def _deploy(world: _World, entries) -> None:
    world.sql("SET check_function_bodies = off")
    for _name, up in entries:
        world.sql(up)
    world.sql("RESET check_function_bodies")


def _kinds(operations) -> list[tuple[str, str]]:
    return [(operation.kind, operation.key) for operation in operations]


def test_new_functions_are_created_the_inner_one_first(world, monkeypatch):
    """The alphabet put the wrapper first: "function stock_ledger_all() does
    not exist"."""
    world.apply(monkeypatch, _model(*_AFTER))

    assert world.sql("SELECT qty FROM stock_ledger(2)") == [(2,)]


def test_a_ledger_pair_gains_a_column_and_gives_it_back(world, monkeypatch):
    _deploy(world, _BEFORE)
    before = world.objects()
    with pytest.raises(psycopg2.errors.InvalidFunctionDefinition):
        world.sql(_AFTER[1][1])

    operations, refusals, notices = world.plan(_model(*_AFTER))

    assert (refusals, notices) == ([], [])
    assert _kinds(operations) == [
        ("recreate_routine", "ledger:stock_ledger_all:definition"),
        ("recreate_routine", "ledger:stock_ledger:definition"),
    ]
    world.apply(monkeypatch, _model(*_AFTER))
    assert world.sql("SELECT sku, qty FROM stock_ledger(2)") == [("b", 2)]
    assert world.plan(_model(*_AFTER)) == ([], [], [])

    # Newest first, the old wrapper comes back while the inner one still
    # returns the new columns.
    world.rollback(monkeypatch)
    assert world.objects() == before
    assert world.sql("SELECT * FROM stock_ledger(2)") == [(2, "b")]


_LABEL_OLD = (
    "CREATE OR REPLACE FUNCTION label(p_id bigint) RETURNS integer "
    "AS $$ SELECT p_id::integer $$ LANGUAGE sql IMMUTABLE"
)
_LABEL_NEW = _LABEL_OLD.replace("integer", "bigint")


def test_what_hangs_on_the_function_goes_and_comes_back_whole(world, monkeypatch):
    """A view on it, a view on that view, a function reading the view, and a
    switched-off trigger whose WHEN calls it: owner, grants, comments, options
    and state survive, forward and back."""
    _deploy(world, [("label", _LABEL_OLD)])
    reader = world.reader
    world.sql(
        f"""
        CREATE FUNCTION stamp() RETURNS trigger AS $$ BEGIN RETURN NEW; END $$
          LANGUAGE plpgsql;
        CREATE VIEW labels WITH (security_barrier=true) AS
          SELECT id, label(id) AS label FROM ledger WHERE sku IN ('a', 'b');
        CREATE VIEW top_labels AS SELECT max(label) AS top FROM labels;
        CREATE FUNCTION top_label() RETURNS text LANGUAGE sql
          BEGIN ATOMIC SELECT top::text FROM top_labels; END;
        CREATE TRIGGER labelled BEFORE INSERT ON ledger FOR EACH ROW
          WHEN (label(NEW.id) > 0) EXECUTE FUNCTION stamp();
        ALTER TABLE ledger DISABLE TRIGGER labelled;
        REVOKE ALL ON FUNCTION label(bigint) FROM PUBLIC;
        GRANT EXECUTE ON FUNCTION label(bigint) TO "{reader}" WITH GRANT OPTION;
        COMMENT ON FUNCTION label(bigint) IS 'it''s a label';
        ALTER VIEW labels OWNER TO "{reader}";
        GRANT USAGE ON SCHEMA "{world.schema}" TO "{reader}";
        GRANT SELECT ON ledger TO "{reader}";
        GRANT SELECT ON top_labels TO PUBLIC;
        COMMENT ON VIEW top_labels IS 'top';
        """
    )
    model = _model(
        ("label", _LABEL_NEW),
        (
            "stamp",
            "CREATE FUNCTION stamp() RETURNS trigger AS $$ BEGIN RETURN NEW; END $$ LANGUAGE plpgsql",
        ),
        # Declared somewhere, so the plan holds nothing but the change.
        (
            "top_label",
            "CREATE FUNCTION top_label() RETURNS text LANGUAGE sql BEGIN ATOMIC SELECT 1; END",
        ),
    )
    before = world.objects()

    operations, refusals, _ = world.plan(model)

    assert refusals == []
    (operation,) = operations
    assert operation.kind == "recreate_routine"
    assert operation.safety == "locking"
    world.apply(monkeypatch, model)

    after = world.objects()
    assert [row[1] for row in after] == [row[1] for row in before]
    # Everything but the text that names the new type is as it was.
    assert [row[3:] for row in after] == [row[3:] for row in before]
    assert world.sql("SELECT top_label()") == [("2",)]
    assert world.sql("SELECT pg_typeof(label) FROM labels LIMIT 1") == [("bigint",)]
    assert world.plan(model)[0] == []

    world.rollback(monkeypatch)
    assert world.objects() == before


def _acl(world: _World, function: str) -> tuple:
    """Whether PUBLIC and the reader may run it, and its comment."""
    return world.sql(
        "SELECT EXISTS (SELECT 1 FROM aclexplode(COALESCE(p.proacl, "
        "acldefault('f', p.proowner))) a WHERE a.grantee = 0), "
        f"has_function_privilege('{world.reader}', p.oid, 'EXECUTE'), "
        "obj_description(p.oid, 'pg_proc') FROM pg_proc p "
        f"WHERE p.oid = '{function}'::regprocedure"
    )[0]


def test_an_entry_with_missing_halves_is_undone_whole(world, monkeypatch):
    """Its trigger, its index and a second function were missing, and each of
    them uses the rebuilt function: the rollback stopped on the first."""
    _deploy(world, [("label", _LABEL_OLD)])
    world.sql(
        "CREATE FUNCTION stamp() RETURNS trigger AS $$ BEGIN RETURN NEW; END $$ "
        "LANGUAGE plpgsql"
    )
    stamp = (
        "stamp",
        "CREATE FUNCTION stamp() RETURNS trigger AS $$ BEGIN RETURN NEW; END $$ LANGUAGE plpgsql",
    )
    up = (
        f"{_LABEL_NEW}; "
        "CREATE FUNCTION doubled(p_id bigint DEFAULT label(1)) RETURNS bigint "
        "AS $$ SELECT 2 * label(p_id) $$ LANGUAGE sql; "
        "CREATE TRIGGER labelled BEFORE INSERT ON ledger FOR EACH ROW "
        "WHEN (label(NEW.id) > 0) EXECUTE FUNCTION stamp(); "
        "CREATE UNIQUE INDEX ledger_label_u ON ledger (label(id))"
    )
    model = _model(("label", up), stamp)
    before = world.objects()

    operations, refusals, _ = world.plan(model)

    assert refusals == []
    assert _kinds(operations) == [("recreate_routine", "ledger:label:definition")]
    assert 'DROP ROUTINE IF EXISTS "doubled"(bigint)' in operations[0].reverse_sql
    world.apply(monkeypatch, model)
    assert world.sql("SELECT doubled()") == [(2,)]
    assert world.plan(model) == ([], [], [])

    world.rollback(monkeypatch)
    assert world.objects() == before
    assert world.sql("SELECT to_regclass('ledger_label_u')") == [(None,)]


def test_a_release_that_also_closes_the_function_leaves_it_closed(world, monkeypatch):
    """The model changes the result and revokes PUBLIC in one entry: the old
    grants came back after the REVOKE. A second function of the entry, which
    needs the first, is closed the same way; a grant the model does not speak
    of stays."""
    pair = [
        ("label", _LABEL_OLD),
        (
            "top",
            "CREATE FUNCTION top() RETURNS integer LANGUAGE sql "
            "BEGIN ATOMIC SELECT label(1); END",
        ),
    ]
    _deploy(world, pair)
    world.sql(
        f"""
        COMMENT ON FUNCTION label(bigint) IS 'old';
        GRANT EXECUTE ON FUNCTION label(bigint) TO "{world.reader}";
        COMMENT ON FUNCTION top() IS 'old top';
        """
    )
    up = (
        f"{_LABEL_NEW}; REVOKE ALL ON FUNCTION label(bigint) FROM PUBLIC; "
        "COMMENT ON FUNCTION label(bigint) IS 'new'; "
        "CREATE OR REPLACE FUNCTION top() RETURNS integer LANGUAGE sql "
        "BEGIN ATOMIC SELECT label(1)::integer; END; "
        "REVOKE ALL ON FUNCTION top() FROM PUBLIC"
    )
    model = _model(("label", up))
    assert _acl(world, "label(bigint)") == (True, True, "old")

    world.apply(monkeypatch, model)

    assert _acl(world, "label(bigint)") == (False, True, "new")
    assert _acl(world, "top()") == (False, False, "old top")
    assert world.plan(model) == ([], [], [])


def test_new_argument_types_leave_no_second_overload(world, monkeypatch):
    _deploy(world, [("label", _LABEL_OLD)])
    before = world.objects()
    model = _model(("label", _LABEL_OLD.replace("p_id bigint", "p_id text")))

    world.apply(monkeypatch, model)
    assert world.sql(
        "SELECT oid::regprocedure::text FROM pg_proc WHERE proname = "
        f"'label' AND pronamespace = '{world.schema}'::regnamespace"
    ) == [("label(text)",)]
    assert world.plan(model) == ([], [], [])

    world.rollback(monkeypatch)
    assert world.objects() == before


def test_a_default_added_in_place_is_taken_away_by_a_rebuild(world, monkeypatch):
    _deploy(world, [("label", _LABEL_OLD)])
    before = world.objects()
    model = _model(("label", _LABEL_OLD.replace("p_id bigint", "p_id bigint DEFAULT 7")))

    assert _kinds(world.plan(model)[0]) == [
        ("replace_routine", "ledger:label:definition")
    ]
    world.apply(monkeypatch, model)
    assert world.sql("SELECT label()") == [(7,)]

    world.rollback(monkeypatch)
    assert world.objects() == before


def test_an_index_on_the_function_is_refused(world):
    _deploy(world, [("label", _LABEL_OLD)])
    world.sql("CREATE INDEX ledger_label_idx ON ledger (label(id))")

    _, refusals, _ = world.plan(_model(("label", _LABEL_NEW)))

    assert "index ledger_label_idx" in refusals[0]


def test_a_function_over_a_table_not_there_yet_is_refused(world):
    """``CREATE OR REPLACE`` would be refused in the apply; with the same body the plan
    said nothing at all."""
    body = "AS $$ SELECT NULL $$ LANGUAGE sql"
    _deploy(world, [("f", f"CREATE FUNCTION f() RETURNS SETOF ledger {body}")])
    wanted = f"CREATE OR REPLACE FUNCTION f() RETURNS SETOF brand_new {body}"

    operations, refusals, _ = world.plan(_model(("f", wanted)))

    assert operations == []
    assert "function f()" in refusals[0] and "brand_new" in refusals[0]


def test_a_new_overload_over_a_table_of_the_same_plan(world):
    """``f(integer)`` stands as declared; the new one names a table the plan creates
    first. It was refused, and by a sentence that was not true."""
    one = "CREATE OR REPLACE FUNCTION f(a integer) RETURNS integer AS $$ SELECT 1 $$ LANGUAGE sql"
    two = (
        "CREATE OR REPLACE FUNCTION f(a brand_new, b integer DEFAULT 2) RETURNS integer "
        "AS $$ SELECT 2 $$ LANGUAGE sql"
    )
    _deploy(world, [("one", one)])
    model = _model(("one", one), ("two", two))

    def overloads():
        return [
            name
            for (name,) in world.sql(
                "SELECT oid::regprocedure::text FROM pg_proc WHERE proname = 'f' "
                f"AND pronamespace = '{world.schema}'::regnamespace ORDER BY 1"
            )
        ]

    (operation,), refusals, _ = world.plan(model)
    assert refusals == []

    world.sql("CREATE TABLE brand_new (id bigint)")  # the plan's create_table
    world.sql(operation.forward_sql)
    assert overloads() == ["f(brand_new,integer)", "f(integer)"]
    assert world.plan(model) == ([], [], [])

    world.sql(operation.reverse_sql)
    assert overloads() == ["f(integer)"]


def test_a_partitioned_table_s_trigger_comes_back_with_each_partition_s_state(
    world, monkeypatch
):
    _deploy(world, [("label", _LABEL_OLD)])
    world.sql(
        """
        CREATE FUNCTION stamp() RETURNS trigger AS $$ BEGIN RETURN NEW; END $$
          LANGUAGE plpgsql;
        CREATE TABLE part (id bigint) PARTITION BY HASH (id);
        CREATE TABLE part_0 PARTITION OF part FOR VALUES WITH (MODULUS 2, REMAINDER 0);
        CREATE TABLE part_1 PARTITION OF part FOR VALUES WITH (MODULUS 2, REMAINDER 1);
        CREATE TRIGGER labelled BEFORE INSERT ON part FOR EACH ROW
          WHEN (label(NEW.id) > 0) EXECUTE FUNCTION stamp();
        ALTER TABLE part_1 DISABLE TRIGGER labelled;
        """
    )
    before = [row for row in world.objects() if row[0] == "trigger"]
    assert [row[3] for row in before] == ["O", "O", "D"]
    model = _model(
        ("label", _LABEL_NEW),
        (
            "stamp",
            "CREATE FUNCTION stamp() RETURNS trigger AS $$ BEGIN RETURN NEW; END $$ LANGUAGE plpgsql",
        ),
    )

    world.apply(monkeypatch, model)

    assert [row for row in world.objects() if row[0] == "trigger"] == before


def test_undeclared_functions_go_and_come_back(world, monkeypatch):
    """The pair no model declares any more; an extension's are not ours."""
    _deploy(world, _BEFORE)
    world.sql(f'CREATE EXTENSION IF NOT EXISTS citext SCHEMA "{world.schema}"')
    before = [row for row in world.objects() if row[1].startswith("stock")]

    operations, _, notices = world.plan(_model())

    assert notices == []
    assert _kinds(operations) == [
        ("drop_function", "function:stock_ledger(bigint)"),
        ("drop_function", "function:stock_ledger_all()"),
    ]
    world.apply(monkeypatch, _model())
    assert world.plan(_model()) == ([], [], [])

    world.rollback(monkeypatch)
    assert [row for row in world.objects() if row[1].startswith("stock")] == before


def test_a_function_a_replaced_trigger_leaves_behind_goes_in_the_same_plan(
    world, monkeypatch
):
    def guard(function: str) -> tuple[str, str]:
        return (
            "guard",
            f"CREATE OR REPLACE FUNCTION {function}() RETURNS trigger AS "
            "$$ BEGIN RETURN NEW; END $$ LANGUAGE plpgsql; "
            "CREATE OR REPLACE TRIGGER guard BEFORE INSERT ON ledger "
            f"FOR EACH ROW EXECUTE FUNCTION {function}()",
        )

    _deploy(world, [guard("old_guard")])

    operations, _, notices = world.plan(_model(guard("new_guard")))

    assert notices == []
    assert operations[-1].key == "function:old_guard()"
    world.apply(monkeypatch, _model(guard("new_guard")))
    assert world.plan(_model(guard("new_guard"))) == ([], [], [])

    # A trigger no model declares keeps its function, and says so.
    operations, _, notices = world.plan(_model())
    assert operations == []
    assert "trigger guard" in notices[0]


def test_a_failed_rebuild_leaves_everything_as_it_was(world, monkeypatch):
    """The view reads a column the new result no longer has: the batch is one
    transaction, so nothing of it stays."""
    _deploy(world, _AFTER)
    world.sql("CREATE VIEW quantities AS SELECT a.qty FROM stock_ledger_all() a")
    before = world.objects()

    with pytest.raises(AssertionError, match="qty"):
        world.apply(monkeypatch, _model(*_BEFORE))

    assert world.objects() == before


def test_a_structure_clone_derives_the_same_plan_and_runs_it(
    world, monkeypatch, tmp_path
):
    """What ``--rehearse`` does. The clone has no grants, other OIDs and a view
    text parsed once more; the artifact must still be the plan it derives."""
    _deploy(world, [*_BEFORE, ("label", _LABEL_OLD)])
    world.sql(
        f"""
        CREATE TABLE channel (id bigint, kind varchar(20));
        CREATE VIEW labels AS SELECT label(id) AS label FROM channel
          WHERE kind IN ('a', 'b');
        REVOKE ALL ON FUNCTION label(bigint) FROM PUBLIC;
        GRANT EXECUTE ON FUNCTION label(bigint) TO "{world.reader}";
        """
    )
    model = _model(*_AFTER, ("label", _LABEL_NEW))
    operations, refusals, _ = world.plan(model)
    assert refusals == []
    artifact = tmp_path / "plan.json"
    artifact.write_text(
        json.dumps(
            {
                "plan_id": plan_id(operations),
                "operations": [as_dict(operation) for operation in operations],
            }
        )
    )
    source = os.environ["DB_DATABASE"]
    params = {**_params(source), "user": _params(source)["user"] or os.getenv("USER")}
    name = f"{source}_fnclone"
    Scratch.recreate(params, name)
    try:
        Scratch.clone_structure(params, source, name)
        clone = _World(name, world.schema)
        try:
            clone.sql(f'SET search_path TO "{world.schema}"')
            clone.apply(monkeypatch, model, artifact=str(artifact))
            assert clone.plan(model) == ([], [], [])
        finally:
            clone.connection.close()
    finally:
        Scratch.drop(params, name)
