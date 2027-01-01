"""A fill the deployed table's own trigger would refuse.

A constraint trigger can only refuse: it is told which columns it judges, and a change
of one nobody accounted for raises at commit. A fill is such a change on every row it
writes, so its plan read clean and the apply stopped on its first commit. What the
trigger asks for is the application's to give, never a planner's.

A fill that writes no row changes nothing, so the ROWS are asked, by a preflight: once
the application has filled them, the same plan goes through.

Which trigger a fill meets follows from the order of a plan (``Operation._ddl_precedence``):
the one statement of a NOT NULL recipe runs before the triggers are renewed, so the
deployed ones judge it; a batched fill runs after them, so the declared ones do too.
"""

from __future__ import annotations

import re
from dataclasses import replace

from cara.schema.DeclaredRoutines import declared_routines
from cara.schema.LiveSchema import LiveSchema, declared_columns
from cara.schema.Operation import Operation

_JUDGES_UPDATES_RE = re.compile(
    r"\bCONSTRAINT\s+TRIGGER\b.*?\bUPDATE\b.*?\bEXECUTE\s+(?:FUNCTION|PROCEDURE)\b"
    r"[^(]*\((?P<arguments>.*)\)",
    re.IGNORECASE | re.DOTALL,
)


def _judged_columns(definition: str) -> set[str]:
    """What the trigger is told by name, if it is a constraint trigger that sees
    updates: a plain trigger is told columns to build a value from them."""
    match = _JUDGES_UPDATES_RE.search(definition)
    return set(re.findall(r"'([^']*)'", match["arguments"])) if match else set()


def _judge(column: str, triggers: dict[str, str]) -> str | None:
    return next(
        (name for name in sorted(triggers) if column in _judged_columns(triggers[name])),
        None,
    )


def _fillable_row(table: str, column: str, where: str | None) -> str:
    """The query that finds a row the fill of ``column`` would write.

    One question before and after the plan adds the column, so a stopped apply resumes
    under the plan that was reviewed: where the table has no such column yet, the name
    falls to the outer NULL and every row the fill covers answers.
    """
    limited = f" AND ({where})" if where is not None else ""
    return (
        f'SELECT 1 FROM (SELECT NULL) AS absent("{column}") WHERE EXISTS '
        f'(SELECT 1 FROM "{table}" WHERE "{column}" IS NULL{limited})'
    )


def _asked(operation: Operation, params: dict, judge: str, *, there: bool) -> Operation:
    column = operation.key.removesuffix(":backfill")
    source = "default" if params.get("backfill_from") is None else "backfill_from"
    remedy = (
        "Fill them through the code that accounts for the change, then plan again"
        if there
        else f"Declare the column nullable and without its {source} first, fill it "
        "through the code that accounts for the change, then tighten it"
    )
    return replace(
        operation,
        preflight_sql=_fillable_row(
            operation.table, column.rpartition(".")[2], params.get("backfill_where")
        ),
        preflight_failure=(
            f"{column} is NULL in rows its {source} would fill, and the constraint "
            f"trigger '{judge}' judges that column: the fill is refused at commit. "
            f"{remedy}"
        ),
    )


def ask_judged_rows(
    planned: list[dict], live: LiveSchema, operations: list[Operation]
) -> list[Operation]:
    """The plan's operations, each fill a trigger judges asking first whether there is
    a row for it to write."""
    models = {model["table"]: model for model in planned}
    asked = []
    for operation in operations:
        if operation.kind == "backfill_column":
            table = operation.table
            column = operation.key.removesuffix(":backfill").rpartition(".")[2]
            triggers = dict((live.trigger_definitions or {}).get(table, {}))
            if operation.batch_column:
                triggers |= _declared_triggers(models[table])
            judge = _judge(column, triggers)
            if judge is not None:
                operation = _asked(
                    operation,
                    declared_columns(models[table])[column]["params"],
                    judge,
                    there=column in live.tables[table],
                )
        asked.append(operation)
    return asked


def _declared_triggers(model: dict) -> dict[str, str]:
    return {
        name: statement
        for routine in declared_routines(model)
        for name, statement in routine["triggers"]
    }


__all__ = ["ask_judged_rows"]
