"""The model's declarations as the SERVER spells them.

A declared CHECK or index is compared to the live one only after Postgres has
deparsed both: each declaration the database also has by name is attached to
a TEMP copy of its table and read back with ``pg_get_constraintdef`` or
``pg_get_indexdef``. Nothing touches the real table.

Split out of :mod:`cara.schema.LiveSchema`, which only reads the catalogue;
this is the one place introspection WRITES: a temp relation that carries the
table's own name, inside a transaction that is always rolled back
(:func:`probe_table`).

"Could not ask" must not read as "nothing drifted". An index declaration the
probe could not build is recorded with the server's reason
(``LiveSchema.uncompared_indexes``) and both gates report it; a lost database
propagates.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager, suppress
from dataclasses import replace

from cara.exceptions import QueryException
from cara.schema.DeclaredIndex import index_parts
from cara.schema.LiveSchema import LiveSchema, constraint_body

_logger = logging.getLogger("cara.schema")

#: What a probed CHECK or index is called on the copy. Fixed: a label carrying
#: the table's name would be cut at 63 bytes and not be found again.
_LABEL = "_cara_probe"


@contextmanager
def probe_table(connection, target: str, table: str, kind: str, refused=None):
    """A TEMP copy of ``table``'s columns under the table's OWN name, gone on
    exit; yields the name, or None when the server refuses the copy (a role
    without TEMP), logged and told to ``refused``.

    The name is the table's because a declaration may be written through it:
    ``WHERE jsonb_path_exists(sales_order.data, ...)`` cannot be built on a
    relation called anything else, and an index left unspelled for that was
    passed over in silence (Synkronus dev, 2026-12-29).

    One transaction, always rolled back. Outside one the connection hands its
    session back after every statement, so the next could reach a session with
    no copy in it; and a copy left behind on a pooled session would stand in
    front of the real table for whoever borrows that session next. A statement
    that may be refused goes through :func:`probe_step`.

    Only a refused STATEMENT is caught: a lost database propagates, so the
    gate fails instead of reading clean.
    """
    connection.begin()
    try:
        probe = table
        try:
            connection.query(
                f'CREATE TEMP TABLE "{table}" (LIKE "{target}"."{table}")', ()
            )
        except QueryException as exc:
            _logger.warning(
                "schema probe for %s refused; its declared %s definitions are not "
                "compared this run",
                table,
                kind,
                exc_info=True,
            )
            if refused is not None:
                refused(exc)
            probe = None
        yield probe
    finally:
        connection.rollback()


@contextmanager
def probe_step(connection):
    """One statement (or a few) of the probe that the server may refuse: a
    savepoint, so a refusal leaves the probe usable for the next one."""
    connection.begin()
    try:
        yield
    except BaseException:
        connection.rollback()
        raise
    connection.commit()


def _refusal(exc: Exception) -> str:
    """The server's own sentence, without the statement it echoes."""
    return (str(exc).strip().splitlines() or [repr(exc)])[0]


def normalize_declared_checks(
    live_schema,
    live: LiveSchema,
    declared: dict[str, list[tuple[str, str]]],
    schema_name: str | None = None,
    reshapes: dict[str, list[str]] | None = None,
) -> LiveSchema:
    """Have the server spell the model's CHECKs, so they compare to the live ones.

    ``reshapes`` (``cara.schema.ConstraintDrift.probe_reshapes``) gives the
    probe the POST-plan columns first, so a CHECK naming a column the same
    plan renames or adds is spelled rather than skipped.

    ``declared`` is ``{table: [(name, expression), ...]}``. For each table the
    database has, a TEMP table copies its columns (:func:`probe_table`) and
    takes each declared CHECK — that the database also has — ``NOT VALID``,
    and ``pg_get_constraintdef`` reads it back in exactly the spelling the
    live constraint has. Nothing touches the real table.

    Best effort: a role without TEMP, or an expression the probe cannot
    attach, leaves that CHECK out — and a CHECK left out is never called
    changed.

    The same fixpoint as :func:`normalize_declared_indexes`, for the same
    reason: the declaration is spelled twice and the live definition once
    more, so a CHECK that went through ``pg_dump`` reads the same as one that
    never did.
    """
    target = schema_name or live_schema.get_schema() or "public"
    manager = live_schema.query_executor.connection_manager
    connection = manager.create_connection_instance()
    found: dict[str, dict[str, str]] = {}
    respelled: dict[str, dict[str, str]] = {}
    try:
        for table, checks in sorted(declared.items()):
            present = live.checks.get(table, set())
            wanted = [(name, expr) for name, expr in checks if name in present]
            live_bodies = live.constraint_definitions.get(table, {})
            if not wanted or table not in live.tables:
                continue
            with probe_table(connection, target, table, "check") as probe:
                if probe is None:
                    continue
                for clause in (reshapes or {}).get(table, []):
                    # A clause that does not apply leaves the CHECK naming
                    # its column unspelled — replaced, never called clean.
                    with suppress(QueryException), probe_step(connection):
                        connection.query(f'ALTER TABLE pg_temp."{probe}" {clause}', ())
                for position, (name, expression) in enumerate(wanted):
                    spelled = _spell_check(
                        connection,
                        probe,
                        f"{_LABEL}_d{position}",
                        f"CHECK ({expression})",
                    )
                    spelled = (
                        _spell_check(
                            connection,
                            probe,
                            f"{_LABEL}_e{position}",
                            constraint_body(spelled),
                        )
                        or spelled
                    )
                    if spelled:
                        found.setdefault(table, {})[name] = spelled
                    again = _spell_check(
                        connection,
                        probe,
                        f"{_LABEL}_l{position}",
                        constraint_body(live_bodies.get(name)),
                    )
                    if again:
                        respelled.setdefault(table, {})[name] = again
    finally:
        manager.release(connection)
    # The snapshot is frozen: the spelled CHECKs come back on a copy.
    return replace(
        live,
        declared_check_definitions=found,
        respelled_check_definitions=respelled,
    )


def _spell_check(connection, probe: str, label: str, body: str) -> str | None:
    """Attach ``body`` as ``label`` on the probe table; the server's
    ``pg_get_constraintdef`` of it, or None when it would not attach."""
    if not body:
        return None
    try:
        with probe_step(connection):
            connection.query(
                f'ALTER TABLE pg_temp."{probe}" ADD CONSTRAINT "{label}" {body} '
                "NOT VALID",
                (),
            )
            rows = connection.query(
                "SELECT pg_get_constraintdef(oid) AS definition "
                "FROM pg_constraint WHERE conrelid = %s::regclass AND conname = %s",
                (f'pg_temp."{probe}"', label),
            )
    except QueryException:
        # An expression the probe cannot attach is left unspelled, which is
        # never called changed. An outage is not that, and propagates.
        _logger.debug("CHECK probe could not attach %s", label, exc_info=True)
        return None
    row = rows[0] if isinstance(rows, list) and rows else rows
    if isinstance(row, dict) and row.get("definition"):
        return str(row["definition"])
    return None


def normalize_declared_indexes(
    live_schema,
    live: LiveSchema,
    declared: dict[str, list[tuple[str, bool, str]]],
    schema_name: str | None = None,
    reshapes: dict[str, list[str]] | None = None,
) -> LiveSchema:
    """Have the server spell the model's indexes, so they compare to the live ones.

    ``declared`` is ``{table: [(name, unique, rest), ...]}`` — ``rest`` being
    everything after the table in the model's ``CREATE INDEX`` (``("a", "b")``,
    ``USING gin (...) WHERE ...``). Same mechanism as
    :func:`normalize_declared_checks`: each declaration the database also has
    BY NAME is built on a TEMP copy of the real table (:func:`probe_table`),
    and ``pg_get_indexdef`` reads it back in exactly the spelling the live
    index has — casts, ``USING btree``, opclasses, ``INCLUDE``, the
    parenthesised predicate. Nothing touches the real table.

    The server deparsing BOTH sides is the point. Normalising the model's DDL
    by hand would be a second SQL parser (``lower((counterparty)::text)`` is
    what ``LOWER(counterparty)`` reads back as), and comparing structured
    ``pg_index`` columns cannot reach a raw ``__indexes__`` statement without
    parsing it first. A declaration the probe cannot build is not called
    changed and not called clean either: the server's reason is kept in
    ``uncompared_indexes`` and both gates report it.

    One server spelling is not yet a fixpoint. Re-parsing a STORED
    definition can move a cast — ``(ARRAY['a'::varchar])::text[]`` comes
    back as ``ARRAY[('a'::varchar)::text]`` — and an index rebuilt by
    ``ALTER COLUMN TYPE`` or restored from a dump stores the re-parsed form.
    So the declaration is spelled twice (built, read back, built from what
    was read), the live definition once more, and the two compare at that
    fixpoint: the same index never reads as changed because of its history.

    ``reshapes`` (``cara.schema.ConstraintDrift.probe_reshapes``) are the
    column renames and adds the same plan runs. The live indexes are built
    BEFORE them and read after, so a renamed column is renamed inside the
    index too, as Postgres does it on the real table; the declared ones are
    built after them, on the columns they were written for.
    """
    target = schema_name or live_schema.get_schema() or "public"
    manager = live_schema.query_executor.connection_manager
    connection = manager.create_connection_instance()
    found: dict[str, dict[str, str]] = {}
    respelled: dict[str, dict[str, str]] = {}
    uncompared: dict[str, dict[str, str]] = {}
    try:
        for table, indexes in sorted(declared.items()):
            present = live.index_definitions.get(table, {})
            wanted = [entry for entry in indexes if entry[0] in present]
            if not wanted or table not in live.tables:
                continue
            reasons: dict[str, str] = {}

            def refuse_all(exc, wanted=wanted, reasons=reasons):
                reasons.update({entry[0]: _refusal(exc) for entry in wanted})

            with probe_table(connection, target, table, "index", refuse_all) as probe:
                if probe is not None:
                    found[table], respelled[table] = _spell_indexes(
                        connection,
                        probe,
                        wanted,
                        present,
                        (reshapes or {}).get(table, []),
                        reasons,
                    )
            if reasons:
                uncompared[table] = reasons
    finally:
        manager.release(connection)
    return replace(
        live,
        declared_index_definitions=found,
        respelled_index_definitions=respelled,
        uncompared_indexes=uncompared,
    )


def _spell_indexes(
    connection,
    probe: str,
    wanted: list[tuple[str, bool, str]],
    present: dict[str, str],
    reshapes: list[str],
    reasons: dict[str, str],
) -> tuple[dict[str, str], dict[str, str]]:
    """``(declared, live)`` spellings by index name on one probe table; a
    declaration the server refuses goes to ``reasons`` instead."""
    built: dict[str, str] = {}
    for position, (name, _unique, _rest) in enumerate(wanted):
        label = f"{_LABEL}_l{position}"
        parts = index_parts(present[name])
        # A live definition that will not build again is compared as stored.
        with suppress(QueryException):
            if parts is not None:
                _build_index(connection, probe, label, parts)
                built[name] = label
    for clause in reshapes:
        # A clause that does not apply leaves the index naming its column
        # refused below, which is reported.
        with suppress(QueryException), probe_step(connection):
            connection.query(f'ALTER TABLE pg_temp."{probe}" {clause}', ())
    respelled = {
        name: _index_definition(connection, label) for name, label in built.items()
    }

    declared: dict[str, str] = {}
    for position, (name, unique, rest) in enumerate(wanted):
        try:
            first = f"{_LABEL}_d{position}"
            _build_index(connection, probe, first, (unique, rest))
            again = f"{_LABEL}_e{position}"
            _build_index(
                connection,
                probe,
                again,
                index_parts(_index_definition(connection, first)),
            )
            declared[name] = _index_definition(connection, again)
        except QueryException as exc:
            _logger.debug("index probe could not build %s", name, exc_info=True)
            reasons[name] = _refusal(exc)
    return declared, respelled


def _build_index(connection, probe: str, label: str, parts: tuple[bool, str]) -> None:
    """Build ``(unique, rest)`` as ``label`` on the probe table."""
    unique, rest = parts
    with probe_step(connection):
        connection.query(
            f'CREATE {"UNIQUE " if unique else ""}INDEX "{label}" '
            f'ON pg_temp."{probe}"{rest}',
            (),
        )


def _index_definition(connection, label: str) -> str:
    """The server's ``pg_get_indexdef`` of an index built on the probe."""
    rows = connection.query(
        "SELECT pg_get_indexdef(%s::regclass) AS definition",
        (f'pg_temp."{label}"',),
    )
    return str(rows[0]["definition"])


__all__ = [
    "normalize_declared_checks",
    "normalize_declared_indexes",
    "probe_step",
    "probe_table",
]
