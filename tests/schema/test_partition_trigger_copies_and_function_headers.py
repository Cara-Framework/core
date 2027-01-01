"""Two guards ``schema:check`` / ``schema:plan`` read as in sync while they were not.

1. **A trigger switched off on ONE partition** (cold hunt 2026-12-19,
   cara-schema-tooling-4-01). A row trigger of a partitioned table fires
   through its copy on each partition, and every copy has its own
   ``tgenabled``. ``ALTER TABLE event_log_p07 DISABLE TRIGGER
   event_log_immutable`` (a hand data fix) left that partition's rows
   editable, but the disabled-trigger read keyed the copy by the PARTITION,
   which the live catalogue hides, so nothing was reported or planned. The
   copy is now reported under the partitioned table and switched back on
   with ``ALTER TABLE ONLY`` (a plain one recurses into every partition, so
   its reverse would switch off copies that were never off).

2. **A function whose header changed under the same body**
   (cara-schema-tooling-4-02). SECURITY DEFINER <-> INVOKER, ``SET
   search_path``, ``plan_cache_mode`` and the like were never compared: only
   ``prosrc`` and the language were. The declaration is now created as a
   ``pg_temp`` function and its ``pg_get_functiondef`` compared, name taken
   out, with the live one.

The Postgres half needs a migrated scratch and a role that may create a
schema there (neither the runtime role nor the scratch's owner may)::

    api/scripts/test-env.sh --db <label> --role superuser -- \
        ../../api/venv/bin/python -m pytest -q tests/schema/<this file>
"""

from __future__ import annotations

import os
import uuid

import pytest

from cara.eloquent.connections.PostgresConnection import PostgresConnection
from cara.eloquent.schema.SchemaConnectionManager import SchemaConnectionManager
from cara.schema import (
    DeclaredFunction,
    LiveSchema,
    changed_routines,
    disabled_triggers,
    introspect,
)
from cara.schema.DeclaredRoutines import function_shape
from cara.schema.NamedDdlProbe import _spell_function, read_named_ddl

_GUARD_UP = (
    "CREATE OR REPLACE FUNCTION ledger_reject() RETURNS trigger "
    "AS $$ BEGIN RAISE EXCEPTION 'ledger is append-only'; END $$ "
    "LANGUAGE plpgsql; "
    "CREATE TRIGGER ledger_immutable BEFORE UPDATE OR DELETE ON ledger "
    "FOR EACH ROW EXECUTE FUNCTION ledger_reject()"
)


def _purge_up(security: str, schema: str = "public") -> str:
    return (
        "CREATE OR REPLACE FUNCTION ledger_purge(p_id bigint) RETURNS integer "
        "LANGUAGE plpgsql "
        f"{security} SET search_path = {schema}, pg_temp "
        "AS $$ BEGIN DELETE FROM ledger WHERE id = p_id; RETURN 1; END $$"
    )


def _model(security: str = "SECURITY INVOKER", schema: str = "public") -> dict:
    return {
        "table": "ledger",
        "indexes": [
            {"name": "ledger_immutable", "up": _GUARD_UP},
            {"name": "ledger_purge", "up": _purge_up(security, schema)},
        ],
    }


# --- the plan, from a live read -------------------------------------------


def _partitioned_live(**extra) -> LiveSchema:
    return LiveSchema(
        tables={"ledger": {"id": {"data_type": "bigint"}}},
        checks={},
        indexes={},
        constraint_indexes={},
        triggers={"ledger": {"ledger_immutable"}},
        functions={"ledger_reject", "ledger_purge"},
        partitioning={
            "ledger": {
                "key": "HASH (id)",
                "children": {"ledger_p0": "x", "ledger_p1": "y"},
            }
        },
        **extra,
    )


def test_a_trigger_off_on_one_partition_is_switched_on_there_only():
    live = _partitioned_live(
        disabled_triggers={
            "ledger": {
                "ledger_immutable": (
                    (("ledger_p1", "ledger_immutable", "D"),),
                    None,
                    None,
                    None,
                )
            }
        }
    )

    (operation,) = disabled_triggers(_model(), "ledger", live)

    assert operation.kind == "enable_trigger"
    assert operation.key == "ledger:ledger_immutable:enable"
    assert operation.forward_sql == (
        'ALTER TABLE ONLY "ledger_p1" ENABLE TRIGGER "ledger_immutable"'
    )
    assert operation.reverse_sql == (
        'ALTER TABLE ONLY "ledger_p1" DISABLE TRIGGER "ledger_immutable"'
    )
    assert "ledger_p1" in operation.reason


def test_a_trigger_off_on_an_unpartitioned_table_keeps_its_statement():
    live = LiveSchema(
        tables={"audit": {"id": {"data_type": "bigint"}}},
        checks={},
        indexes={},
        constraint_indexes={},
        disabled_triggers={
            "audit": {
                "guard": ((("audit", "guard", "R"),), None, None, None),
                "RI_ConstraintTrigger_c_2": (
                    (("audit", "RI_ConstraintTrigger_c_2", "D"),),
                    "audit_tenant_id_foreign",
                    "audit",
                    "FOREIGN KEY (tenant_id) REFERENCES tenant(id)",
                ),
                "RI_ConstraintTrigger_c_1": (
                    (("audit", "RI_ConstraintTrigger_c_1", "D"),),
                    "audit_tenant_id_foreign",
                    "audit",
                    "FOREIGN KEY (tenant_id) REFERENCES tenant(id)",
                ),
            }
        },
    )
    model = {
        "table": "audit",
        "indexes": [
            {
                "name": "guard",
                "up": "CREATE TRIGGER guard BEFORE DELETE ON audit "
                "FOR EACH ROW EXECUTE FUNCTION f()",
            }
        ],
    }

    enable, enforce = disabled_triggers(model, "audit", live)

    assert enable.forward_sql == 'ALTER TABLE "audit" ENABLE TRIGGER "guard"'
    assert enable.reverse_sql == 'ALTER TABLE "audit" ENABLE REPLICA TRIGGER "guard"'
    assert enable.reason == "trigger guard is replica-only in the database"
    assert enforce.key == "audit:audit_tenant_id_foreign:enforce"
    assert enforce.forward_sql == (
        'ALTER TABLE "audit" ENABLE TRIGGER "RI_ConstraintTrigger_c_1", '
        'ENABLE TRIGGER "RI_ConstraintTrigger_c_2"'
    )
    assert enforce.preflight_sql


_LIVE_PURGE = (
    "CREATE OR REPLACE FUNCTION public.ledger_purge(p_id bigint)\n"
    " RETURNS integer\n LANGUAGE plpgsql\n SECURITY DEFINER\n"
    " SET search_path TO 'public', 'pg_temp'\n"
    "AS $function$ BEGIN DELETE FROM ledger WHERE id = p_id; RETURN 1; END $function$\n"
)


def _purge_live(declared: str) -> LiveSchema:
    statement = _purge_up("SECURITY INVOKER")
    return _partitioned_live(
        function_definitions={
            "ledger_purge": [
                {
                    "source": "BEGIN DELETE FROM ledger WHERE id = p_id; RETURN 1; END",
                    "language": "plpgsql",
                    "arguments": "bigint",
                    "definition": _LIVE_PURGE,
                }
            ]
        },
        declared_function_definitions={
            " ".join(statement.split()): DeclaredFunction(
                "ledger_purge", function_shape(declared), "bigint"
            )
        },
    )


def test_a_function_whose_security_changed_under_the_same_body_is_replaced():
    declared = _LIVE_PURGE.replace("SECURITY DEFINER", "SECURITY INVOKER").replace(
        "public.ledger_purge", "pg_temp_3._cara_function_probe"
    )

    operations = changed_routines(_model(), "ledger", _purge_live(declared))

    (operation,) = [o for o in operations if o.kind == "replace_routine"]
    assert "function ledger_purge()" in operation.reason
    assert "SECURITY INVOKER" in operation.forward_sql
    assert operation.reverse_sql == _LIVE_PURGE


def test_a_function_spelled_the_same_under_another_name_is_not_drift():
    declared = _LIVE_PURGE.replace(
        "public.ledger_purge", 'pg_temp_3."_cara_function_probe"'
    )

    assert changed_routines(_model(), "ledger", _purge_live(declared)) == []


# --- a real database -------------------------------------------------------

_INTEGRATION = os.getenv("CARA_RUN_INTEGRATION") == "1" and os.getenv(
    "DB_DATABASE", ""
).startswith("synk_scratch_")


def _connection(schema: str, *, pooled: bool = True) -> PostgresConnection:
    """Cara's own connection, as ``schema:check`` gets one: it hands its
    session back after every statement outside a transaction. Pooled as both
    deployables configure it; unpooled, every statement is a new session."""
    details = {"schema": schema, "connection_pooling_enabled": pooled}
    if pooled:
        details["connection_pooling_max_size"] = 2
    return PostgresConnection(
        host=os.getenv("DB_HOST", "127.0.0.1"),
        port=os.getenv("DB_PORT", "5432"),
        database=os.environ["DB_DATABASE"],
        user=os.getenv("DB_USERNAME") or None,
        password=os.getenv("DB_PASSWORD") or None,
        full_details=details,
    )


def _introspector(_raw, schema: str):
    class _Manager:
        def create_connection_instance(self):
            return _connection(schema)

        release = staticmethod(SchemaConnectionManager.release)

    class _Executor:
        connection_manager = _Manager()

        def get_query_result(self, sql):
            reader = _connection(schema)
            try:
                return reader.query(sql)
            finally:
                SchemaConnectionManager.release(reader)

    class _Schema:
        query_executor = _Executor()

        def get_schema(self):
            return schema

    return _Schema()


@pytest.fixture
def scratch():
    if not _INTEGRATION:
        pytest.skip("set CARA_RUN_INTEGRATION=1 and DB_DATABASE named synk_scratch_*")
    import psycopg2

    raw = psycopg2.connect(
        dbname=os.environ["DB_DATABASE"],
        host=os.getenv("DB_HOST", "127.0.0.1"),
        port=os.getenv("DB_PORT", "5432"),
        user=os.getenv("DB_USERNAME") or None,
        password=os.getenv("DB_PASSWORD") or None,
    )
    raw.autocommit = True
    schema = f"trig_{uuid.uuid4().hex[:8]}"
    try:
        with raw.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{schema}"')
            cur.execute(f'SET search_path TO "{schema}"')
        yield raw, schema
    finally:
        with raw.cursor() as cur:
            cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        raw.close()


def _sql(raw, statement: str):
    with raw.cursor() as cur:
        cur.execute(statement)
        return cur.fetchall() if cur.description else []


def _plan(raw, schema: str, model: dict):
    introspector = _introspector(raw, schema)
    live = read_named_ddl(introspector, introspect(introspector), [model], schema)
    return changed_routines(model, "ledger", live)


def _states(raw) -> dict[str, str]:
    return {
        relation: state
        for relation, state in _sql(
            raw,
            "SELECT c.relname, t.tgenabled::text FROM pg_trigger t "
            "JOIN pg_class c ON c.oid = t.tgrelid "
            "WHERE t.tgname = 'ledger_immutable' "
            "AND c.relnamespace = current_schema()::regnamespace",
        )
    }


def test_a_partition_guard_and_a_function_header_on_postgres(scratch):
    raw, schema = scratch
    _sql(
        raw,
        "CREATE TABLE ledger (id bigint NOT NULL, note text) PARTITION BY HASH (id); "
        "CREATE TABLE ledger_p0 PARTITION OF ledger "
        "FOR VALUES WITH (MODULUS 2, REMAINDER 0); "
        "CREATE TABLE ledger_p1 PARTITION OF ledger "
        "FOR VALUES WITH (MODULUS 2, REMAINDER 1)",
    )
    _sql(raw, _GUARD_UP)
    # Deployed with the owner's rights; the model has since moved to INVOKER.
    _sql(raw, _purge_up("SECURITY DEFINER", schema))
    _sql(raw, "INSERT INTO ledger (id, note) SELECT g, 'a' FROM generate_series(1, 8) g")
    (in_p1,) = _sql(raw, "SELECT min(id) FROM ledger_p1")[0]

    # The hand data fix: one partition's copy switched off, never back on.
    _sql(raw, "ALTER TABLE ledger_p1 DISABLE TRIGGER ledger_immutable")
    _sql(raw, f"UPDATE ledger SET note = 'edited' WHERE id = {in_p1}")  # not refused

    operations = _plan(raw, schema, _model("SECURITY INVOKER", schema))

    assert sorted(operation.kind for operation in operations) == [
        "enable_trigger",
        "replace_routine",
    ], operations
    (enable,) = [o for o in operations if o.kind == "enable_trigger"]
    (changed,) = [o for o in operations if o.kind == "replace_routine"]
    assert enable.key == "ledger:ledger_immutable:enable"
    assert enable.forward_sql == (
        'ALTER TABLE ONLY "ledger_p1" ENABLE TRIGGER "ledger_immutable"'
    )
    # Only the purge function differs: the guard and its trigger read the same.
    assert changed.key == "ledger:ledger_purge:definition"
    assert changed.reason.startswith("function ledger_purge()")
    assert "SECURITY DEFINER" in changed.reverse_sql

    _sql(raw, enable.forward_sql)
    assert set(_states(raw).values()) == {"O"}
    with pytest.raises(Exception, match="append-only"):
        _sql(raw, f"UPDATE ledger SET note = 'again' WHERE id = {in_p1}")

    # The reverse puts back exactly the copy that was off.
    _sql(raw, enable.reverse_sql)
    assert _states(raw) == {"ledger": "O", "ledger_p0": "O", "ledger_p1": "D"}
    _sql(raw, enable.forward_sql)

    # Switched off on the whole tree: every copy, the parent's own included.
    _sql(raw, "ALTER TABLE ledger DISABLE TRIGGER ledger_immutable")
    (enable,) = [
        o
        for o in _plan(raw, schema, _model("SECURITY INVOKER", schema))
        if o.kind == "enable_trigger"
    ]
    assert enable.forward_sql.count("ALTER TABLE ONLY") == 3, enable.forward_sql
    _sql(raw, enable.forward_sql)
    assert set(_states(raw).values()) == {"O"}

    # Applying the replace converges: nothing is planned afterwards.
    (replace,) = [
        o
        for o in _plan(raw, schema, _model("SECURITY INVOKER", schema))
        if o.kind == "replace_routine"
    ]
    _sql(raw, replace.forward_sql)
    assert _plan(raw, schema, _model("SECURITY INVOKER", schema)) == []


def test_every_migrated_function_reads_back_as_itself(scratch):
    """No false drift: each plpgsql / SQL function of the migrated schema,
    created again from the server's own text in ``pg_temp``, is spelled the
    same — SECURITY, SET options, volatility and all."""
    raw, _schema = scratch
    _sql(raw, "SET search_path TO public")
    rows = _sql(
        raw,
        "SELECT p.proname, pg_get_functiondef(p.oid) FROM pg_proc p "
        "JOIN pg_language l ON l.oid = p.prolang "
        "WHERE p.pronamespace = 'public'::regnamespace AND p.prokind = 'f' "
        "AND l.lanname IN ('plpgsql', 'sql') AND NOT EXISTS ("
        "SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_proc'::regclass "
        "AND d.objid = p.oid AND d.deptype = 'e')",
    )
    assert rows, "the migrated scratch must carry functions"
    connection = _connection("public")
    unspelled, differing = [], []
    try:
        for name, definition in rows:
            spelled = _spell_function(connection, name, definition)
            if spelled is None:
                unspelled.append(name)
            elif function_shape(spelled["definition"]) != function_shape(definition):
                differing.append(name)
    finally:
        SchemaConnectionManager.release(connection)

    assert differing == []
    assert unspelled == []


@pytest.mark.parametrize("pooled", [True, False], ids=["pooled", "unpooled"])
def test_the_function_probe_spells_through_cara_s_own_connection(scratch, pooled, caplog):
    """The CREATE in ``pg_temp`` and the read-back share one session even
    though Cara's connection hands its session back after every statement:
    unpooled, the read used to land on a new session, find no probe and fall
    back to the body comparison without a word."""
    _raw, schema = scratch
    connection = _connection(schema, pooled=pooled)
    try:
        spelled = _spell_function(
            connection, "ledger_purge", _purge_up("SECURITY DEFINER", schema)
        )
        # The probe went with the transaction's rollback.
        (left,) = connection.query(
            "SELECT count(*) AS n FROM pg_proc "
            "WHERE pronamespace = pg_my_temp_schema() AND proname = %s",
            ("_cara_function_probe",),
        )
    finally:
        SchemaConnectionManager.release(connection)

    assert spelled is not None
    assert "SECURITY DEFINER" in spelled["definition"]
    assert spelled["arguments"] == "bigint"
    assert left["n"] == 0
    assert "could not spell" not in caplog.text


def test_a_function_the_probe_cannot_build_says_so_and_why(scratch, caplog):
    _raw, schema = scratch
    connection = _connection(schema)
    refused = (
        "CREATE OR REPLACE FUNCTION ledger_purge(p_id bigint) RETURNS integer "
        "LANGUAGE no_such_language AS $$ x $$"
    )
    try:
        with caplog.at_level("WARNING", logger="cara.schema"):
            assert _spell_function(connection, "ledger_purge", refused) == {
                "unbuildable": 'language "no_such_language" does not exist'
            }
        # The refused CREATE did not leave the session in an aborted transaction.
        assert connection.query("SELECT 1 AS one") == [{"one": 1}]
    finally:
        SchemaConnectionManager.release(connection)

    assert "could not spell ledger_purge" in caplog.text
    assert "not SECURITY, SET" in caplog.text
