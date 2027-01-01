"""What one ``__indexes__`` entry creates, object by object, and how each is undone.

An entry is one ``up``: often a function and the trigger that runs it. Its own
``down`` undoes the WHOLE entry, so it is the right reverse only where nothing
of the entry was there before. Where half of it was, the reverse drops the
objects the plan made and leaves the others: a ``down`` replayed there dropped
the live function, or a live column with its values, because an index beside it
had been missing.

Objects come in the order the text creates them. Undone the other way round,
each one goes before what it depends on.

And how the statement runs: :func:`runs_concurrently` (outside a transaction) and
:func:`locks_table` (writers wait) are asked here by plan, partition check and
rollback alike. Both read the STATEMENTS, never what a function's body or a comment says.
"""

from __future__ import annotations

import re
from collections.abc import Collection

from cara.schema.Creation import Creation
from cara.schema.DeclaredIndex import quoted_name, stored_name
from cara.schema.FunctionRebuild import declared_arguments, drop_function_sql
from cara.schema.LiveSchema import LiveSchema

#: Per kind, the statement that creates it. A column added by named DDL (a
#: GENERATED ``tsvector`` the model DSL has no builder for) exists in no
#: ``fields`` dict; an extension lives in a schema-wide catalogue and its entry
#: is conventionally labelled ``ext_pg_trgm``, not after the extension. A
#: statistics object (``CREATE STATISTICS``: what the planner knows of an
#: expression) has a namespace of its own too.
_CREATES = {
    "index": r"CREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:CONCURRENTLY\s+)?"
    r"(?:IF\s+NOT\s+EXISTS\s+)?",
    "constraint": r"ADD\s+CONSTRAINT\s+",
    "trigger": r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:CONSTRAINT\s+)?TRIGGER\s+",
    "function": r"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(?:\"?\w+\"?\.)?",
    "extension": r"CREATE\s+EXTENSION\s+(?:IF\s+NOT\s+EXISTS\s+)?",
    "column": r"ADD\s+COLUMN\s+(?:IF\s+NOT\s+EXISTS\s+)?",
    "statistics_object": r"CREATE\s+STATISTICS\s+(?:IF\s+NOT\s+EXISTS\s+)?",
}
_CREATION_RES = {
    kind: re.compile(rf'{head}"?(?P<name>\w+)"?', re.IGNORECASE)
    for kind, head in _CREATES.items()
}
#: ``ALTER COLUMN c SET STATISTICS n`` reads as ``statistics:c=n``, matched
#: against :attr:`LiveSchema.column_statistics`.
_CREATION_RES["statistics"] = re.compile(
    r"ALTER\s+COLUMN\s+\"?(?P<name>\w+)\"?\s+SET\s+STATISTICS\s+(?P<target>\d+)",
    re.IGNORECASE,
)

_COMMENT_RE = re.compile(r"--[^\n]*|/\*.*?\*/", re.DOTALL)
#: What can hold a ``;`` that ends nothing, and the ``;`` that does.
_TOKEN_RE = re.compile(
    r"(?P<tag>\$(?:[a-z_]\w*)?\$).*?(?P=tag)"
    r"|\be'(?:[^'\\]|\\.|'')*'|'(?:[^']|'')*'|\"[^\"]*\"|--[^\n]*|/\*.*?\*/"
    r"|\b(?P<open>BEGIN\s+ATOMIC|CASE)\b|\b(?P<close>END)\b|(?P<stop>;)",
    re.IGNORECASE | re.DOTALL,
)


#: What may stand before a statement's first word.
_LEADING = r"(?:\s+|--[^\n]*(?:\n|\Z)|/\*.*?\*/)*"
_RUNS_CONCURRENTLY_RE = re.compile(
    _LEADING + r"(?:(?:CREATE\s+(?:UNIQUE\s+)?|DROP\s+)INDEX|REINDEX\s+\w+)"
    r"\s+CONCURRENTLY\b",
    re.IGNORECASE | re.DOTALL,
)
_LOCKS_TABLE_RE = re.compile(
    r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:CONSTRAINT\s+)?TRIGGER\b"
    r"|\bDROP\s+TRIGGER\b"
    r"|\bCREATE\s+(?:UNIQUE\s+)?INDEX\b(?!\s+CONCURRENTLY\b)|\bALTER\s+TABLE\b",
    re.IGNORECASE,
)


def creations(up_sql: str) -> list[Creation]:
    """Every object ``up_sql`` creates, in the order of its text."""
    return sorted(
        (
            Creation(
                kind,
                stored_name(match["name"]),
                match.start(),
                int(match["target"]) if kind == "statistics" else None,
            )
            for kind, pattern in _CREATION_RES.items()
            for match in pattern.finditer(up_sql)
        ),
        key=lambda creation: creation.start,
    )


def statement_end(sql: str, position: int) -> int:
    """Where the statement ``position`` is in ends: its ``;``, or the end.

    Quoted text, comments, ``BEGIN ATOMIC`` bodies and a ``DO`` block are
    stepped over whole.
    """
    depth = 0
    for token in _TOKEN_RE.finditer(sql):
        if token["open"]:
            depth += 1
        elif token["close"]:
            depth = max(depth - 1, 0)
        elif token["stop"] and not depth and token.start() >= position:
            return token.start()
    return len(sql)


def runs_concurrently(sql: str | None) -> bool:
    """Whether ``sql`` is an index built or dropped ``CONCURRENTLY``: the server
    refuses it inside a transaction, so it is a statement of its own and the word is
    in its head."""
    return _RUNS_CONCURRENTLY_RE.match(sql or "") is not None


def locks_table(sql: str) -> bool:
    """Whether a statement of ``sql`` makes a table's writers wait: a trigger, an index
    built in place, an ``ALTER TABLE`` (one in a ``DO`` block runs too). A function's
    own statement locks no table, whatever its body does when it is called."""
    kept, position = [], 0
    for creation in creations(sql):
        if creation.kind == "function" and creation.start >= position:
            kept.append(sql[position : creation.start])
            position = statement_end(sql, creation.start)
    kept.append(sql[position:])
    return _LOCKS_TABLE_RE.search(_COMMENT_RE.sub(" ", " ".join(kept))) is not None


def undo_creation(creation: Creation, up_sql: str, table: str, live: LiveSchema) -> str:
    """The statement that takes ``creation`` away again, and nothing else."""
    name = quoted_name(creation.name)
    if creation.kind == "function":
        return drop_function_sql(creation.name, _arguments(creation, up_sql, live))
    if creation.kind == "trigger":
        return f'DROP TRIGGER IF EXISTS "{creation.name}" ON "{table}"'
    if creation.kind == "constraint":
        return f'ALTER TABLE "{table}" DROP CONSTRAINT IF EXISTS {name}'
    if creation.kind == "column":
        return f'ALTER TABLE "{table}" DROP COLUMN IF EXISTS "{creation.name}"'
    if creation.kind == "statistics":
        # -1: the column had no target of its own.
        before = live.column_statistics.get(table, {}).get(creation.name, -1)
        return (
            f'ALTER TABLE "{table}" ALTER COLUMN "{creation.name}" '
            f"SET STATISTICS {before}"
        )
    if creation.kind == "statistics_object":
        return f"DROP STATISTICS IF EXISTS {name}"
    return f"DROP {creation.kind.upper()} IF EXISTS {name}"


def undo_missing(
    up_sql: str, table: str, live: LiveSchema, missing: Collection[str]
) -> str:
    """The reverse of an entry of which only ``missing`` was created."""
    return "; ".join(
        undo_creation(creation, up_sql, table, live)
        for creation in reversed(creations(up_sql))
        if creation.object_name in missing
    )


def _arguments(creation: Creation, up_sql: str, live: LiveSchema) -> str | None:
    """The argument types of a declared function as the server spells them, or as
    declared where it could not; None when it was not asked."""
    text = " ".join(up_sql[creation.start :].split())
    return next(
        (
            declared_arguments(up_sql[creation.start :])
            if function.arguments is None
            else function.arguments
            for statement, function in live.declared_function_definitions.items()
            if text.startswith(statement)
        ),
        None,
    )


__all__ = [
    "creations",
    "locks_table",
    "runs_concurrently",
    "statement_end",
    "undo_creation",
    "undo_missing",
]
