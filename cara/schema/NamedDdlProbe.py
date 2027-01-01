"""The live triggers and functions, and the declared ones as the SERVER spells them.

What :mod:`cara.schema.NamedDdlBodies` compares:

* **A function** as the SERVER spells it: the declared statement is created
  as a ``pg_temp`` function in the probe session and its
  ``pg_get_functiondef`` is compared, name taken out, with the live one. A
  body comparison alone (``prosrc`` and the language) let a function switch
  between SECURITY DEFINER and INVOKER, or change its ``SET search_path``,
  volatility, strictness or result type, and never reach a deployed
  database. Only a declaration the probe cannot build falls back to the
  body: what ``pg_proc`` stores verbatim, against the declared quoted body.
  Bodies are not checked on the probe (``check_function_bodies``): a
  function reading a column, or another function's result, that this same
  plan is about to add was refused there and fell back to the body, which
  had not changed, so its new result was never planned.
  One it cannot build because it names what this plan is about to create is
  refused where the database has a function of the name that no other
  declaration accounts for (``_function_change``).
  Whitespace is the only thing normalized on either path, because PL/pgSQL
  keeps the source exactly as written.
* **A trigger** as the SERVER spells it: the declared statement is run on a
  session TEMP copy of the table and ``pg_get_triggerdef`` reads it back,
  the same probe :mod:`cara.schema.LiveSchema` uses for CHECKs, because the
  server reorders events and deparses ``WHEN`` clauses.
"""

from __future__ import annotations

import logging
import re
from dataclasses import replace

from cara.eloquent import sqlstate_of
from cara.exceptions import QueryException
from cara.schema.DeclaredFunction import DeclaredFunction
from cara.schema.DeclaredRoutines import (
    _flat,
    _on_relation,
    declared_routines,
    function_shape,
    trigger_shape,
)
from cara.schema.DeclaredSpelling import probe_step, probe_table
from cara.schema.Dependant import read_dependants
from cara.schema.LiveSchema import LiveSchema, sql_literal

#: The same head as declared or as the server spells it, for the probe.
_CREATE_HEAD_RE = re.compile(
    r"CREATE\s+(?:OR\s+REPLACE\s+)?(?P<kind>FUNCTION|PROCEDURE)\s+[^(]+\(",
    re.IGNORECASE,
)

_logger = logging.getLogger("cara.schema")


def read_named_ddl(
    live_schema, live: LiveSchema, models: list[dict], schema_name: str | None = None
) -> LiveSchema:
    """Live trigger/function definitions, and the declared triggers as the
    server spells them on a TEMP probe of their table.

    Best effort on the probe, as for CHECKs: a declared trigger that would not
    build there is left out, and one left out is never called changed.
    """
    target = schema_name or live_schema.get_schema() or "public"
    run = live_schema.query_executor.get_query_result
    triggers: dict[str, dict[str, str]] = {}
    for row in (
        run(
            "SELECT c.relname AS table_name, t.tgname AS trigger_name, "
            "pg_get_triggerdef(t.oid) AS definition "
            "FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = '{sql_literal(target)}' AND NOT t.tgisinternal"
        )
        or []
    ):
        triggers.setdefault(row["table_name"], {})[row["trigger_name"]] = str(
            row["definition"]
        )
    # A guard that exists but does not fire (``DISABLE TRIGGER`` left behind
    # by a hand data fix, or ``DISABLE TRIGGER ALL`` switching a FOREIGN KEY's
    # internal triggers off) reads as present by name AND by body.
    #
    # A row trigger of a partitioned table fires through its CLONE on each
    # partition, and every clone has its own ``tgenabled``: ``ALTER TABLE
    # event_log_p07 DISABLE TRIGGER event_log_immutable`` leaves the parent's
    # row enabled and that partition's rows editable. Partitions are hidden
    # from the live catalogue (``LivePartitions.without_partitions``), so a
    # clone keyed by its own relation was never looked at. Each one is keyed
    # by the ROOT table of its tree (``pg_partition_root``) and its ROOT
    # trigger (``tgparentid``), and keeps the relation it is off on; a
    # FOREIGN KEY trigger is reported under its ROOT constraint
    # (``conparentid``) and the root of the table that key constrains.
    disabled: dict[str, dict[str, tuple]] = {}
    for row in (
        run(
            "WITH RECURSIVE off AS ("
            "SELECT t.oid AS trigger_oid, t.tgname, t.tgenabled::text AS state, "
            "t.tgrelid, t.tgparentid, "
            "CASE WHEN t.tgisinternal THEN con.oid END AS constraint_oid "
            "FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "LEFT JOIN pg_constraint con ON con.oid = t.tgconstraint "
            f"WHERE n.nspname = '{sql_literal(target)}' "
            "AND t.tgenabled IN ('D', 'R') "
            "AND (NOT t.tgisinternal OR con.contype = 'f')"
            "), trigger_root AS ("
            "SELECT trigger_oid AS clone, trigger_oid AS root, tgparentid AS parent "
            "FROM off "
            "UNION SELECT r.clone, p.oid, p.tgparentid "
            "FROM trigger_root r JOIN pg_trigger p ON p.oid = r.parent"
            "), constraint_root AS ("
            "SELECT con.oid AS clone, con.oid AS root, con.conparentid AS parent "
            "FROM off JOIN pg_constraint con ON con.oid = off.constraint_oid "
            "UNION SELECT r.clone, p.oid, p.conparentid "
            "FROM constraint_root r JOIN pg_constraint p ON p.oid = r.parent"
            ") "
            "SELECT root_table.relname AS table_name, "
            "root_trigger.tgname AS trigger_name, "
            "relation.relname AS relation_name, off.tgname AS relation_trigger, "
            "off.state, root_con.conname AS constraint_name, "
            "constrained.relname AS constrained_table, "
            "pg_get_constraintdef(root_con.oid) AS constraint_definition "
            "FROM off JOIN pg_class relation ON relation.oid = off.tgrelid "
            "JOIN pg_class root_table ON root_table.oid = "
            "COALESCE(pg_partition_root(off.tgrelid), off.tgrelid) "
            "JOIN trigger_root tr ON tr.clone = off.trigger_oid AND tr.parent = 0 "
            "JOIN pg_trigger root_trigger ON root_trigger.oid = tr.root "
            "LEFT JOIN constraint_root cr "
            "ON cr.clone = off.constraint_oid AND cr.parent = 0 "
            "LEFT JOIN pg_constraint root_con ON root_con.oid = cr.root "
            "LEFT JOIN pg_class constrained ON constrained.oid = "
            "COALESCE(pg_partition_root(root_con.conrelid), root_con.conrelid) "
            "ORDER BY 1, 2, 3, 4"
        )
        or []
    ):
        switched = disabled.setdefault(row["table_name"], {})
        earlier = switched.get(row["trigger_name"])
        switched[row["trigger_name"]] = (
            (earlier[0] if earlier else ())
            + ((row["relation_name"], row["relation_trigger"], str(row["state"])),),
            row.get("constraint_name"),
            row.get("constrained_table"),
            row.get("constraint_definition"),
        )
    # An extension's functions are the extension's: no model declares them, and
    # one a model does declare beside them is another overload.
    function_rows = (
        run(
            "SELECT p.oid::bigint AS oid, p.proname AS name, p.prosrc AS source, "
            "l.lanname AS language, p.prokind::text AS kind, "
            "oidvectortypes(p.proargtypes) AS arguments, "
            "pg_get_functiondef(p.oid) AS definition "
            "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
            "JOIN pg_language l ON l.oid = p.prolang "
            f"WHERE n.nspname = '{sql_literal(target)}' AND p.prokind IN ('f', 'p') "
            "AND NOT EXISTS (SELECT 1 FROM pg_depend e "
            "WHERE e.classid = 'pg_proc'::regclass AND e.objid = p.oid "
            "AND e.deptype = 'e') ORDER BY 2, 6"
        )
        or []
    )
    functions: dict[str, list[dict]] = {}

    declared: dict[str, dict[str, str]] = {}
    declared_functions: dict[str, DeclaredFunction] = {}
    manager = live_schema.query_executor.connection_manager
    connection = manager.create_connection_instance()
    try:
        dependants = read_dependants(
            run,
            [row["oid"] for row in function_rows],
            lambda identity, sql: _respell_view(connection, identity, sql),
        )
        for row in function_rows:
            functions.setdefault(row["name"], []).append(
                {
                    "source": _flat(row["source"]),
                    "language": str(row["language"] or "").lower(),
                    "kind": row["kind"],
                    "arguments": row["arguments"],
                    "definition": str(row["definition"]),
                    "dependants": dependants.get(int(row["oid"]), ()),
                }
            )
        for model in models:
            for routine in declared_routines(model):
                # A whole new entry has nothing to compare. Beside one that is
                # there, a missing function is spelled too: the reverse drops
                # it by its arguments.
                if not any(
                    name in functions or name in live.functions
                    for name, _body, _language in routine["functions"]
                ):
                    continue
                for (name, _body, _language), statement in zip(
                    routine["functions"], routine["function_statements"], strict=True
                ):
                    key = _flat(statement)
                    if key in declared_functions:
                        continue
                    declared_functions[key] = _declared_function(
                        connection, name, statement, functions.get(name) or []
                    )
            table = model.get("table")
            present = triggers.get(table, {})
            wanted = [
                pair
                for routine in declared_routines(model)
                for pair in routine["triggers"]
                if pair[0] in present
            ]
            if not wanted or table not in live.tables:
                continue
            with probe_table(connection, target, table, "trigger") as probe:
                if probe is None:
                    continue
                for name, statement in wanted:
                    spelled = _spell_trigger(connection, table, probe, name, statement)
                    if spelled:
                        declared.setdefault(table, {})[name] = trigger_shape(
                            spelled, table, probe
                        )
    finally:
        manager.release(connection)
    return replace(
        live,
        trigger_definitions=triggers,
        declared_trigger_definitions=declared,
        function_definitions=functions,
        declared_function_definitions=declared_functions,
        disabled_triggers=disabled,
    )


_NO_PRIVILEGE = "42501"
#: The session-temporary name a declared function is spelled under.
_FUNCTION_PROBE = "_cara_function_probe"


def _on_probe(statement: str, *, replacing: bool = False) -> str:
    """``statement`` (declared, or the server's own text) creating the probe."""
    verb = "CREATE OR REPLACE" if replacing else "CREATE"
    return _CREATE_HEAD_RE.sub(
        lambda match: f'{verb} {match["kind"]} pg_temp."{_FUNCTION_PROBE}"(',
        statement,
        count=1,
    )


def _spell_function(connection, name: str, statement: str) -> dict:
    """``{"definition", "arguments"}`` of ``statement`` created in ``pg_temp``;
    without them when the server refuses to build it (the caller then compares the
    body alone, and says so), with ``{"unbuildable": its sentence}`` when it is the
    declaration that cannot stand in this database.

    The CREATE and the read run in ONE transaction. Outside a transaction
    Cara's connection hands its session back after every statement, so the
    read could land on a session whose ``pg_temp`` holds no probe (no pool,
    or a pool that hands out another session) and every function fell back
    to the body comparison in silence. The transaction pins the session, and
    its rollback removes the probe.
    """
    refused: QueryException | None = None
    rows = None
    connection.begin()
    try:
        connection.query("SET LOCAL check_function_bodies = off", ())
        connection.query(_on_probe(statement), ())
        rows = connection.query(
            "SELECT pg_get_functiondef(p.oid) AS definition, "
            "oidvectortypes(p.proargtypes) AS arguments FROM pg_proc p "
            "WHERE p.pronamespace = pg_my_temp_schema() AND p.proname = %s",
            (_FUNCTION_PROBE,),
        )
    except QueryException as exc:
        # Refused (a role without TEMP, a type that does not exist yet). A
        # lost database is not that, and propagates.
        refused = exc
    finally:
        connection.rollback()
    row = rows[0] if isinstance(rows, list) and rows else rows
    if isinstance(row, dict) and row.get("definition"):
        return row
    _logger.warning(
        "function probe could not spell %s; only its body and language are "
        "compared this run, not SECURITY, SET or the rest of its header",
        name,
        exc_info=refused,
    )
    state = sqlstate_of(refused) or ""
    # Class 42: what the declaration names is not there. A role without TEMP is of
    # that class too, and says nothing of the declaration.
    if state.startswith("42") and state != _NO_PRIVILEGE:
        return {"unbuildable": str(refused).strip().splitlines()[0]}
    return {}


def _declared_function(
    connection, name: str, statement: str, overloads: list[dict]
) -> DeclaredFunction:
    """The declaration as the server spells it and, where the live overload of
    the same arguments differs, whether ``CREATE OR REPLACE`` gets from one to
    the other."""
    spelled = _spell_function(connection, name, statement)
    if "definition" not in spelled:
        return DeclaredFunction(name, unbuildable=spelled.get("unbuildable"))
    shape, arguments = function_shape(spelled["definition"]), spelled["arguments"]
    current = next((o for o in overloads if o["arguments"] == arguments), None)
    if current is None or function_shape(current["definition"]) == shape:
        return DeclaredFunction(name, shape, arguments)
    return DeclaredFunction(
        name,
        shape,
        arguments,
        replaces=_replaceable(connection, current["definition"], statement),
        restores=_replaceable(connection, statement, current["definition"]),
    )


def _replaceable(connection, present: str, wanted: str) -> bool:
    """Whether the server lets ``CREATE OR REPLACE`` turn ``present`` into
    ``wanted``, asked on the probe and rolled back."""
    connection.begin()
    try:
        connection.query("SET LOCAL check_function_bodies = off", ())
        try:
            connection.query(_on_probe(present), ())
        except QueryException:
            # Nothing to replace on the probe, so the question has no answer:
            # planned as a replace, and apply (or the rehearsal) says so.
            _logger.warning(
                "function probe could not build a definition to replace; whether "
                "CREATE OR REPLACE is enough is unknown until it runs",
                exc_info=True,
            )
            return True
        try:
            connection.query(_on_probe(wanted, replacing=True), ())
        except QueryException:
            return False
        return True
    finally:
        connection.rollback()


def _respell_view(connection, identity: str, create_sql: str) -> str:
    """A view's ``CREATE`` with its query as the server spells it once parsed
    again; as it was where the server refuses the probe."""
    head = f"CREATE VIEW {identity}"
    connection.begin()
    try:
        connection.query(
            create_sql.replace(head, f'CREATE TEMP VIEW "{_FUNCTION_PROBE}"', 1), ()
        )
        rows = connection.query(
            "SELECT rtrim(pg_get_viewdef(c.oid), '; ') AS now, "
            "rtrim(pg_get_viewdef(to_regclass(%s)), '; ') AS stored FROM pg_class c "
            "WHERE c.relnamespace = pg_my_temp_schema() AND c.relname = %s",
            (identity, _FUNCTION_PROBE),
        )
    except QueryException:
        _logger.debug("view probe could not build %s", identity, exc_info=True)
        return create_sql
    finally:
        connection.rollback()
    row = rows[0]
    return create_sql.removesuffix(row["stored"]) + row["now"]


def _spell_trigger(connection, table: str, probe: str, name: str, statement: str):
    on_probe = _on_relation(table).sub(f'ON pg_temp."{probe}"', statement, count=1)
    try:
        with probe_step(connection):
            connection.query(on_probe, ())
            rows = connection.query(
                "SELECT pg_get_triggerdef(oid) AS definition FROM pg_trigger "
                "WHERE tgrelid = %s::regclass AND tgname = %s",
                (f'pg_temp."{probe}"', name),
            )
    except QueryException:
        # A declared trigger the probe cannot build is left unspelled, never
        # called changed. A lost database is not that, and propagates.
        _logger.debug("trigger probe could not build %s", name, exc_info=True)
        return None
    row = rows[0] if isinstance(rows, list) and rows else rows
    return (
        str(row["definition"])
        if isinstance(row, dict) and row.get("definition")
        else None
    )


__all__ = ["read_named_ddl"]
