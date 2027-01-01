"""Functions the database holds and no model declares.

Treated as an undeclared index is: a ``locking`` drop whose reverse is the
server's own definition. A function holds no data, and a fresh install built
from the models does not have it. Two differences:

* A function belongs to the schema, not to a table, so the declarations of
  EVERY model decide, and the operation names the function itself as its
  ``table``.
* Something may still run it. One that keeps a dependant this plan does not
  take away (a trigger no model declares, a view) is reported, not planned:
  the DROP would fail and stop the apply halfway.

An extension's functions never get here (``read_named_ddl``), nor do
procedures and aggregates, which no model can declare.
"""

from __future__ import annotations

import re

from cara.schema.Dependant import Dependant
from cara.schema.FunctionRebuild import drop_function_sql, signature
from cara.schema.LiveSchema import LiveSchema
from cara.schema.NamedDdlBodies import undeclared_overloads
from cara.schema.Objects import created_objects
from cara.schema.Operation import LOCKING, Operation, calls_function

#: Operations after which the named object no longer is what it was.
_TAKES_AWAY = frozenset(
    {
        "drop_check",
        "drop_column",
        "drop_default",
        "drop_index",
        "replace_check",
        "set_default",
        "swap_index",
    }
)


def orphaned_functions(
    models: list[dict], live: LiveSchema, planned: list[Operation]
) -> tuple[list[Operation], list[str]]:
    """``(drops, notices)`` for every live function no model declares.

    ``planned`` are the operations derived so far: a dependant one of them
    replaces or drops does not hold its function back.
    """
    declared = set().union(
        *(
            # Unreadable SQL claims its label, as for an index: over-claiming
            # keeps an orphan one deploy longer, under-claiming drops a live one.
            created_objects(entry["up"]) or {entry.get("name") or ""}
            for model in models
            for entry in model.get("indexes") or []
            if entry.get("up")
        )
    )
    orphans: dict[str, tuple[str, dict]] = {}
    for name, overloads in live.function_definitions.items():
        if name in declared:
            # The operation that creates the declared overload takes these
            # with it; left over beside one that is there, they are orphans.
            spelled = {
                function.arguments
                for function in live.declared_function_definitions.values()
                if function.name == name
            }
            complete = spelled <= {o.get("arguments") for o in overloads}
            overloads = undeclared_overloads(name, live) if spelled and complete else []
        for overload in overloads:
            if overload.get("kind") == "f":
                orphans[signature(name, overload["arguments"])] = (name, overload)

    # A chain of undeclared functions goes together, the outermost first.
    held: dict[str, list[str]] = {}
    while True:
        leaving = {
            f"{name}({overload['arguments']})"
            for label, (name, overload) in orphans.items()
            if label not in held
        }
        newly = {
            label: keepers
            for label, (name, overload) in orphans.items()
            if label not in held
            and (
                keepers := [
                    dependant.description
                    for dependant in overload.get("dependants") or ()
                    if not (
                        dependant.kind == "function"
                        and _bare(dependant.identity) in leaving
                    )
                    and not _released(dependant, name, planned)
                ]
            )
        }
        if not newly:
            break
        held |= newly

    operations = [
        Operation(
            kind="drop_function",
            table=name,
            key=f"function:{name}({overload['arguments']})",
            forward_sql=drop_function_sql(name, overload["arguments"]),
            reverse_sql=overload["definition"],
            safety=LOCKING,
            reason="function in the database that no model declares",
            notes=(
                "rollback creates it again from the server's own definition, with "
                "the grants a new function gets",
                "a call written inside another function's body is not a dependency "
                "Postgres records",
            ),
        )
        for label, (name, overload) in sorted(orphans.items())
        if label not in held
    ]
    notices = [
        f"function {label} exists in the database and no model declares it, but "
        f"{', '.join(keepers)} still uses it, so it is not dropped"
        for label, keepers in sorted(held.items())
    ]
    return operations, notices


def _bare(identity: str | None) -> str:
    """``schema.name(arguments)`` without the schema and quotes."""
    head, _, arguments = (identity or "").partition("(")
    name = head.rsplit(".", 1)[-1].strip('"')
    return f"{name}({arguments}"


def _released(dependant: Dependant, function: str, planned: list[Operation]) -> bool:
    """Whether an operation of this plan drops ``dependant`` or makes it
    without ``function``."""
    if not dependant.table:
        return False
    for operation in planned:
        if operation.table != dependant.table or calls_function(
            operation.forward_sql, function
        ):
            continue
        if dependant.kind == "trigger":
            if re.search(
                rf'\bTRIGGER\s+"?{re.escape(dependant.name)}"?(?!\w)',
                operation.forward_sql,
                re.IGNORECASE,
            ):
                return True
        elif operation.kind in _TAKES_AWAY and re.sub(
            r":(swap|default)$", "", operation.key
        ) in (
            f"{dependant.table}:{dependant.name}",
            f"{dependant.table}.{dependant.name}",
        ):
            return True
    return False


__all__ = ["orphaned_functions"]
