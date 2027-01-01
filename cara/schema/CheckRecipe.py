"""One CHECK a deployed table lacks: how it is attached, then proved.

``ADD CONSTRAINT ... NOT VALID`` reads no row and holds its lock for an instant;
``VALIDATE CONSTRAINT`` reads them all while writers go on, after a preflight asked
whether any row refuses it. Every CHECK lands so, whichever way the model spells it:
a ``field.check`` or an ``__indexes__`` entry (:func:`entry_checks`). An entry run as
it is written read the whole table under its lock, stood ahead of the fill of a
nullable column it is about, and let a plan read clean over rows that refuse it.
"""

from __future__ import annotations

import re

from cara.schema.DeclaredIndex import quoted_name, stored_name
from cara.schema.Operation import LOCKING, Operation

#: ``ADD CONSTRAINT <name> CHECK (``; the body is read from the opening paren.
_NAMED_CHECK_RE = re.compile(
    r"ADD\s+CONSTRAINT\s+\"?(?P<name>\w+)\"?\s+CHECK\s*\(", re.IGNORECASE
)
#: Stands for one ``ADD CONSTRAINT ... CHECK (...)`` in :func:`adds_only_checks`.
_CHECK_MARK = "\0"
_COMMENT_RE = re.compile(r"--[^\n]*|/\*.*?\*/", re.DOTALL)


def _closing_paren(sql: str, start: int) -> int | None:
    """Where the paren that opens at ``start - 1`` closes, quote-aware."""
    depth, position, quote = 1, start, None
    while position < len(sql):
        char = sql[position]
        if quote:
            if char == quote:
                quote = None
        elif char in "'\"":
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return position
        position += 1
    return None


def _checks_in(up_sql: str) -> list[tuple[str, str, int, int]]:
    """``(name, expression, start, end)`` of every ``ADD CONSTRAINT ... CHECK (...)``."""
    found = []
    for match in _NAMED_CHECK_RE.finditer(up_sql):
        closing = _closing_paren(up_sql, match.end())
        body = up_sql[match.end() : closing].strip() if closing is not None else ""
        if body:
            found.append((stored_name(match["name"]), body, match.start(), closing + 1))
    return found


def entry_checks(up_sql: str) -> list[tuple[str, str]]:
    """``(name, expression)`` of every CHECK one ``__indexes__`` entry adds."""
    return [(name, body) for name, body, _start, _end in _checks_in(up_sql)]


def _only_checks_re(table: str) -> re.Pattern[str]:
    """What an entry of ``table`` may say around its CHECKs: the ``ALTER TABLE`` that
    adds them, bare or in a ``DO`` block that asks ``pg_constraint`` for the name."""
    check = rf"{_CHECK_MARK}(?:\s*NOT\s+VALID\b)?"
    name = re.escape(table)
    alter = rf"ALTER\s+TABLE\s+(?:{name}|\"{name}\")\s*{check}(?:\s*,\s*{check})*"
    guarded = (
        r"IF\s+NOT\s+EXISTS\s*\(\s*SELECT\s+1\s+FROM\s+pg_constraint\s+"
        rf"WHERE\s+conname\s*=\s*'\w+'\s*\)\s*THEN\s+{alter}\s*;\s*END\s+IF\s*;\s*"
    )
    return re.compile(
        rf"\s*(?:{alter}(?:\s*;\s*{alter})*"
        rf"|DO\s+(?P<tag>\$\w*\$)\s*BEGIN\s+(?:{guarded})+END\s*;?\s*(?P=tag))\s*;?\s*",
        re.IGNORECASE,
    )


def adds_only_checks(up_sql: str, table: str) -> bool:
    """Whether the entry is ``table``'s CHECKs and nothing else, so each can be attached
    by :func:`attach_check` instead of running the entry.

    Asked of everything the entry says, never of a list of what it must not say: a
    ``SET DEFAULT``, a ``NO INHERIT`` or a ``DROP CONSTRAINT`` beside the CHECK would be
    left out of the plan, and nothing would ever say so.
    """
    around, position = [], 0
    for _name, _body, start, end in _checks_in(up_sql):
        around += [up_sql[position:start], _CHECK_MARK]
        position = end
    around.append(up_sql[position:])
    said = _COMMENT_RE.sub(" ", "".join(around))
    return _only_checks_re(table).fullmatch(said) is not None


def refusing_rows(table: str, expressions: list[str]) -> str:
    """The query that finds a row one of ``expressions`` refuses."""
    refused = " OR ".join(f"NOT ({expression})" for expression in expressions)
    return f'SELECT 1 FROM "{table}" WHERE {refused} LIMIT 1'


def attach_check(table: str, name: str, expression: str) -> list[Operation]:
    """The two steps that give ``table`` a CHECK it does not have."""
    return [
        Operation(
            kind="add_check",
            table=table,
            key=f"{table}:{name}",
            forward_sql=(
                f'ALTER TABLE "{table}" ADD CONSTRAINT {quoted_name(name)} '
                f"CHECK ({expression}) NOT VALID"
            ),
            reverse_sql=(
                f'ALTER TABLE "{table}" DROP CONSTRAINT IF EXISTS {quoted_name(name)}'
            ),
            safety=LOCKING,
            reason="model declares a CHECK constraint absent from the database",
            notes=(
                "attached NOT VALID: existing rows are not scanned here — "
                "the paired VALIDATE does that without blocking writes",
            ),
        ),
        validate_check(
            table,
            name,
            expression,
            reason="prove the existing rows satisfy the attached CHECK",
            failure=(
                f"{table} holds rows violating {name} — repair the data "
                "before validating the constraint"
            ),
            undone_by="the paired ADD CONSTRAINT's reverse removes the constraint",
        ),
    ]


def validate_check(
    table: str, name: str, expression: str, *, reason: str, failure: str, undone_by: str
) -> Operation:
    return Operation(
        kind="validate_check",
        table=table,
        key=f"{table}:{name}:validate",
        forward_sql=f'ALTER TABLE "{table}" VALIDATE CONSTRAINT {quoted_name(name)}',
        reverse_sql=None,
        safety=LOCKING,
        reason=reason,
        preflight_sql=refusing_rows(table, [expression]),
        preflight_failure=failure,
        notes=(f"no reverse recorded: validation has nothing to undo — {undone_by}",),
    )


__all__ = [
    "adds_only_checks",
    "attach_check",
    "entry_checks",
    "refusing_rows",
    "validate_check",
]
