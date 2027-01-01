"""Trigger and function BODIES, not just their names.

``__indexes__`` named-DDL entries were compared by NAME only
(``cara.schema.Objects.missing_indexes``: an object that exists is done). On a
scratch migrated from zero, the append-only guard
``reject_audit_log_mutation()`` was replaced with a body that returns NEW and
``schema:check`` still printed "No drift" (overnight schema-deploy c1,
2026-11-14). The deploy direction is worse: a FIX to a trigger body
(``sales_order_closed_at_stamp``, ``product_identifier_condition_resync``)
never reached a deployed database through EVOLVE, and the old body kept
running with every gate reading clean.

So the bodies are compared, each as the SERVER spells it
(:mod:`cara.schema.NamedDdlProbe`), and a trigger that matches and does not fire is
switched on again (:mod:`cara.schema.DisabledTriggers`).

A difference becomes one ``replace_routine`` operation that runs the entry's
own ``up`` (every entry is ``CREATE OR REPLACE``) and whose reverse is the
server's own text of the previous definition. A function that statement cannot
change (another result, other argument types) becomes a ``recreate_routine``
operation instead: dropped and created again with everything that depends on it
(:mod:`cara.schema.FunctionRebuild`). Whether it can is the server's answer on
the probe, not a rule restated here.

An entry is planned by ONE operation, since each runs its whole ``up``. With
something in it changed and something else missing, that is the routine's: it
takes the create's lock class, preflight and notes with it
(:func:`absorb_creates`), and its reverse drops what was missing.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from itertools import pairwise

from cara.exceptions import SchemaPlanRefused
from cara.schema.DeclaredRoutines import (
    _TRIGGER_RE,
    _flat,
    declared_routines,
    function_shape,
    trigger_shape,
)
from cara.schema.DisabledTriggers import disabled_triggers
from cara.schema.EntryStatements import (
    creations,
    locks_table,
    statement_end,
    undo_creation,
)
from cara.schema.FunctionRebuild import merged, rebuild_sql, signature
from cara.schema.LiveSchema import LiveSchema
from cara.schema.Objects import created_objects
from cara.schema.Operation import ADDITIVE, LOCKING, SAFETY_ORDER, Operation

_PLAIN_FUNCTION_RE = re.compile(r"\bCREATE\s+FUNCTION\b", re.IGNORECASE)


def _forward(up: str) -> str:
    """The entry's own statement, made safe to run over an existing object."""
    sql = _PLAIN_FUNCTION_RE.sub("CREATE OR REPLACE FUNCTION", up)
    drops = [
        f'DROP TRIGGER IF EXISTS "{match["name"]}" ON {_trigger_table(sql, match)}'
        for match in _TRIGGER_RE.finditer(sql)
        if not match["replace"]
    ]
    return "; ".join([*drops, sql])


def _trigger_table(sql: str, match: re.Match) -> str:
    target = re.search(r'\bON\s+((?:[\w"]+\.)?[\w"]+)', sql[match.end() :], re.IGNORECASE)
    return target.group(1) if target else '""'


@dataclass(frozen=True)
class _FunctionChange:
    """One declared function the database runs otherwise."""

    name: str
    arguments: str | None
    #: The declaration, as the entry's ``up`` holds it.
    statement: str
    #: The live overloads it takes the place of; empty when only others exist.
    was: tuple[dict, ...]
    #: Whether getting there, and getting back, needs DROP + CREATE.
    rebuild: bool = False
    rebuild_back: bool = False

    @property
    def dependants(self) -> list:
        return merged(overload.get("dependants") or () for overload in self.was)

    @property
    def unmakeable(self) -> list[str]:
        return [d.description for d in self.dependants if d.kind == "other"]

    def renewed(self) -> list[tuple[str, str]]:
        """``(signature that goes, signature that comes)``, forward."""
        comes = signature(self.name, self.arguments or "")
        return [(signature(self.name, o["arguments"]), comes) for o in self.was]


def undeclared_overloads(name: str, live: LiveSchema) -> list[dict]:
    """The live overloads of a DECLARED function name that no model declares.

    Empty when one declaration of the name could not be spelled: it may be
    any of them.
    """
    if None in _declared_arguments(name, live):
        return []
    return _unaccounted_overloads(name, live)


def _declared_arguments(name: str, live: LiveSchema) -> set[str | None]:
    """The argument types of every declaration of ``name``; None for one the
    server could not spell."""
    return {
        function.arguments
        for function in (live.declared_function_definitions or {}).values()
        if function.name == name
    }


def _unaccounted_overloads(name: str, live: LiveSchema) -> list[dict]:
    """The live overloads of ``name`` that no SPELLED declaration is: each may be
    the one a declaration the server could not spell takes the place of."""
    declared = _declared_arguments(name, live)
    return [
        o
        for o in (live.function_definitions or {}).get(name) or []
        if o.get("arguments") not in declared and o.get("kind", "f") == "f"
    ]


def _function_change(
    name: str, body: str, language: str, statement: str, live: LiveSchema
) -> _FunctionChange | None:
    """How the live function differs from the declared one, or None.

    Spelled by the server (:func:`read_named_ddl`), the whole definition is
    compared with the overload of the SAME argument types, so SECURITY
    DEFINER / INVOKER, ``SET search_path``, volatility, strictness, parallel
    safety and the result type count, not the body alone. Without a spelling
    only the body and the language can be compared.

    A declaration that cannot be built in the database as it stands is a new
    overload where every live function of the name is another declaration's: the
    plan creates it after the table it names. Beside a live one nobody else
    declares it raises ``SchemaPlanRefused``: a plan that said nothing, or
    ``CREATE OR REPLACE``, failed in the apply, with the stack offline.
    """
    overloads = (live.function_definitions or {}).get(name) or []
    declared = (live.declared_function_definitions or {}).get(_flat(statement))
    if declared is not None and declared.unbuildable:
        strays = _unaccounted_overloads(name, live)
        if strays:
            there = ", ".join(f"{name}({o.get('arguments') or ''})" for o in strays)
            raise SchemaPlanRefused(
                f"function {name}(): what the model declares cannot be built in the "
                f"database yet ({declared.unbuildable}), and no other declaration "
                f"accounts for {there}, which is there. Whether the new one takes its "
                f"place cannot be asked. Release what the function names first and "
                f"the function in the release after"
            )
        return _FunctionChange(name, None, statement, ())
    if declared is None or declared.shape is None:
        if not overloads or any(
            o["source"] == body and (not language or o["language"] == language)
            for o in overloads
        ):
            return None
        return _FunctionChange(name, None, statement, tuple(overloads))
    arguments = declared.arguments
    same = [o for o in overloads if o.get("arguments") == arguments]
    if not same:
        # Other argument types are another function to the server: a CREATE OR
        # REPLACE would leave the old overload beside the new one.
        strays = tuple(undeclared_overloads(name, live))
        return _FunctionChange(
            name, arguments, statement, strays, bool(strays), bool(strays)
        )
    if function_shape(same[0]["definition"]) == declared.shape:
        return None
    return _FunctionChange(
        name,
        arguments,
        statement,
        tuple(same),
        rebuild=not declared.replaces,
        rebuild_back=not (declared.replaces and declared.restores),
    )


def changed_routines(model: dict, table: str, live: LiveSchema) -> list[Operation]:
    """Entries whose function or trigger exists by name with another
    definition, then every trigger that exists and does not fire
    (:func:`disabled_triggers`). Raises ``SchemaPlanRefused`` for a function
    that has to be dropped under something that cannot be made again."""
    live_triggers = (live.trigger_definitions or {}).get(table, {})
    spelled = (live.declared_trigger_definitions or {}).get(table, {})
    operations: list[Operation] = []
    present = live.objects_on(table)
    for routine in declared_routines(model):
        created = created_objects(routine["up"])
        if created is None:
            continue
        missing = created - present
        changes = [
            change
            for (name, body, language), statement in zip(
                routine["functions"], routine["function_statements"], strict=True
            )
            if name not in missing
            and (change := _function_change(name, body, language, statement, live))
        ]
        triggers = []
        for name, _statement in routine["triggers"]:
            current, wanted = live_triggers.get(name), spelled.get(name)
            if current and wanted and trigger_shape(current, table) != wanted:
                triggers.append((name, current))
        # Nothing changed: what is missing is ``missing_indexes``' create.
        if changes or triggers:
            operations.append(
                _routine_operation(routine, table, live, changes, triggers, missing)
            )
    return operations + disabled_triggers(model, table, live)


def absorb_creates(operations: list[Operation]) -> list[Operation]:
    """Each entry planned once: the routine operation that runs an entry's
    ``up`` takes the place of the create of its missing half.

    Both run the same ``up``. Planned beside each other, a plain ``CREATE
    TRIGGER`` failed the second run on "already exists" with the plan half
    applied. The create is not simply left out: its lock class, its preflight
    and its notes hold for the operation that now does its work.
    """
    creates = {op.key: op for op in operations if op.kind == "create_index"}
    absorbed: set[str] = set()
    result: list[Operation] = []
    for op in operations:
        entry = op.key.removesuffix(":definition")
        create = creates.get(entry) if op.kind in _ROUTINE_KINDS else None
        if create is not None:
            absorbed.add(entry)
            op = replace(
                op,
                safety=max(op.safety, create.safety, key=SAFETY_ORDER.__getitem__),
                preflight_sql=create.preflight_sql,
                preflight_failure=create.preflight_failure,
                notes=(*op.notes, *create.notes),
            )
        result.append(op)
    return [op for op in result if op.kind != "create_index" or op.key not in absorbed]


#: The operations that run an entry again because something in it changed.
_ROUTINE_KINDS = frozenset({"replace_routine", "recreate_routine"})


def _routine_operation(
    routine: dict,
    table: str,
    live: LiveSchema,
    changes: list[_FunctionChange],
    triggers: list[tuple[str, str]],
    missing: set[str],
) -> Operation:
    """The one operation that brings an entry's functions and triggers to
    their declaration and creates what of it is ``missing``."""
    rebuilt = [change for change in changes if change.rebuild]
    for change in rebuilt:
        if change.unmakeable:
            raise SchemaPlanRefused(
                f"{table}:{routine['label']} — function {change.name}() changes its "
                f"arguments or its result, so it has to be dropped and created "
                f"again, and {', '.join(change.unmakeable)} depends on it: that is "
                f"data or a scan, not a statement the planner can drop and make "
                f"again. Declare the new function under a new name, move what uses "
                f"it, then remove the old one"
            )
    created = created_objects(routine["up"]) or set()
    dependants = merged(change.dependants for change in rebuilt)
    forward = _forward(routine["up"])
    if rebuilt:

        def created_here(d) -> bool:
            return d.name in created and d.table in (None, table)

        renewed = [pair for change in rebuilt for pair in change.renewed()]
        comes_back = {change.name for change in rebuilt} | {
            d.name for d in dependants if d.kind == "function" and created_here(d)
        }
        ends = sorted(
            {
                statement_end(forward, creation.start)
                for creation in creations(forward)
                if creation.kind == "function" and creation.name in comes_back
            }
        )
        forward = rebuild_sql(
            renewed,
            [f"DROP ROUTINE IF EXISTS {was}" for was, _ in renewed],
            [forward[start:end] for start, end in pairwise([0, *ends])],
            dependants,
            created_here,
            forward[ends[-1] :],
        )
    added = [change for change in changes if not change.was]
    relations = sorted({d.table or d.name for d in dependants if d.kind != "function"})
    what = [f"function {change.name}()" for change in changes if change.was]
    what += [f"trigger {name}" for name, _ in triggers]
    why, notes = [], []
    if what:
        why.append(
            f"{', '.join(what)} in the database runs a different definition than the "
            "model declares"
        )
        notes.append("the reverse is the server's own text of the previous definition")
    if rebuilt:
        why.append(
            f"CREATE OR REPLACE cannot change the arguments or the result of "
            f"{', '.join(change.name for change in rebuilt)}"
        )
        notes.append(
            "dropped and created again in one transaction, its owner, grants and "
            "comment kept"
            + (
                f"; made again with it: {', '.join(d.description for d in dependants)}"
                if dependants
                else ""
            )
        )
    if added:
        why.append(
            f"the declared overload of {', '.join(change.name for change in added)} "
            "is missing beside the ones there"
        )
        notes.append("the reverse drops the new overload and leaves the others")
    if missing:
        names = ", ".join(sorted(missing))
        why.append(f"{names} of the same entry is absent from the database")
        notes.append(f"creates {names} too, and the reverse drops it again")
    return Operation(
        kind="recreate_routine" if rebuilt or added else "replace_routine",
        table=table,
        key=f"{table}:{routine['label']}:definition",
        forward_sql=forward,
        reverse_sql=_reverse(routine, table, live, changes, triggers, missing),
        safety=LOCKING if relations or locks_table(forward) else ADDITIVE,
        reason="; ".join(why),
        notes=tuple(
            [*notes, f"locks {', '.join(relations)} while they are made again"]
            if relations
            else notes
        ),
    )


def _reverse(
    routine: dict,
    table: str,
    live: LiveSchema,
    changes: list[_FunctionChange],
    triggers: list[tuple[str, str]],
    missing: set[str],
) -> str | None:
    """Back to the previous definitions, without what was missing; None when
    one of the definitions is unknown.

    Everything that leaves goes first, the last created first: a new trigger
    before the function it runs, a function before the new one its header
    calls. Then the previous objects come back.
    """
    back = [change for change in changes if change.rebuild_back]
    if any(change.unmakeable for change in back):
        return None
    in_place = [change for change in changes if change.was and change not in back]
    if any(len(change.was) != 1 for change in in_place):
        return None

    up = routine["up"]
    leaving = [change.statement for change in changes if change not in in_place]
    respelled = {name for name, _ in triggers}
    drops = [
        undo_creation(creation, up, table, live)
        for creation in reversed(creations(up))
        if creation.object_name in missing
        or (creation.kind == "trigger" and creation.name in respelled)
        or (
            creation.kind == "function"
            and any(up.startswith(statement, creation.start) for statement in leaving)
        )
    ]
    parts = [change.was[0]["definition"] for change in in_place]
    dependants = merged(change.dependants for change in back)
    if back:
        parts.append(
            rebuild_sql(
                [(comes, was) for change in back for was, comes in change.renewed()],
                drops,
                [";\n".join(o["definition"] for change in back for o in change.was)],
                dependants,
            )
        )
    else:
        parts.extend(drops)
    remade = {d.name for d in dependants if d.kind == "trigger" and d.table == table}
    parts.extend(current for name, current in triggers if name not in remade)
    return "; ".join(parts)


__all__ = [
    "absorb_creates",
    "changed_routines",
    "undeclared_overloads",
]
