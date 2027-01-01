"""Triggers that exist, match their declaration and do not fire."""

from __future__ import annotations

from cara.schema.ConstraintDrift import _parsed_foreign_key
from cara.schema.DeclaredRoutines import declared_routines
from cara.schema.LiveSchema import LiveSchema
from cara.schema.Objects import _foreign_key_preflight
from cara.schema.Operation import LOCKING, Operation

#: How a trigger that does not fire was switched off, as the reverse spells it.
_SWITCHED_OFF = {"D": "DISABLE TRIGGER", "R": "ENABLE REPLICA TRIGGER"}


def disabled_triggers(model: dict, table: str, live: LiveSchema) -> list[Operation]:
    """Declared triggers — and FOREIGN KEY enforcement triggers — that exist
    on ``table`` but do not fire.

    ``DISABLE TRIGGER audit_log_immutable`` turns the append-only audit trail
    into an editable table while name and body still match the model, so the
    state itself is compared. Every model trigger is created to fire in
    ``origin`` mode; ``replica`` mode fires only under logical replication
    apply, which is "off" for every application write.

    A partitioned table's trigger is off wherever one of its copies is: on
    the table itself or on a partition (:func:`read_named_ddl` keys both
    under the table). Exactly those copies are switched, each with ``ALTER
    TABLE ONLY``: on a partitioned table a plain ``ENABLE`` / ``DISABLE``
    recurses into every partition, so the reverse would switch off copies
    that were never off.
    """
    switched_off = (live.disabled_triggers or {}).get(table, {})
    if not switched_off:
        return []
    declared = {
        name for routine in declared_routines(model) for name, _ in routine["triggers"]
    }
    partitioned = table in (live.partitioning or {})
    operations: list[Operation] = []
    keys: dict[str, list[tuple[str, str, str]]] = {}
    shapes: dict[str, tuple[str | None, str | None]] = {}
    for name, (copies, constraint, constrained, definition) in sorted(
        switched_off.items()
    ):
        if constraint is not None:
            keys.setdefault(constraint, []).extend(copies)
            shapes[constraint] = (constrained, definition)
            continue
        if name not in declared:
            continue
        operations.append(
            Operation(
                kind="enable_trigger",
                table=table,
                key=f"{table}:{name}:enable",
                forward_sql=_switch(table, copies, partitioned, enable=True),
                reverse_sql=_switch(table, copies, partitioned, enable=False),
                safety=LOCKING,
                reason=(
                    f"trigger {name} is {_off(copies[0][2])}"
                    f"{_where(table, copies)} in the database"
                ),
                notes=(
                    "rows written while it was off were never checked by it; "
                    "enabling it does not re-check them",
                ),
            )
        )
    for constraint, members in sorted(keys.items()):
        operations.append(
            _enforce_foreign_key(
                table, constraint, members, *shapes[constraint], partitioned=partitioned
            )
        )
    return operations


def _off(state: str) -> str:
    return "DISABLED" if state == "D" else "replica-only"


def _relations(copies) -> list[str]:
    return sorted({relation for relation, _, _ in copies})


def _where(table: str, copies) -> str:
    """`` on <partition>, ...`` when a copy that is off is not ``table``'s own."""
    relations = _relations(copies)
    return "" if relations == [table] else f" on {', '.join(relations)}"


def _switch(table: str, copies, partitioned: bool, *, enable: bool) -> str:
    """``ALTER TABLE`` statements switching exactly ``copies`` on, or back to
    the state each was in. ``ONLY`` whenever a partition tree is involved,
    because a partitioned table's ``ENABLE`` / ``DISABLE`` recurses."""
    only = partitioned or any(relation != table for relation, _, _ in copies)
    clauses: dict[str, list[str]] = {}
    for relation, trigger, state in sorted(copies):
        verb = "ENABLE TRIGGER" if enable else _SWITCHED_OFF.get(state, "DISABLE TRIGGER")
        clauses.setdefault(relation, []).append(f'{verb} "{trigger}"')
    return "; ".join(
        f'ALTER TABLE {"ONLY " if only else ""}"{relation}" ' + ", ".join(switches)
        for relation, switches in clauses.items()
    )


def _enforce_foreign_key(
    table: str,
    constraint: str,
    members: list[tuple[str, str, str]],
    constrained: str | None,
    definition: str | None,
    *,
    partitioned: bool = False,
) -> Operation:
    """One operation per FOREIGN KEY whose internal triggers on ``table`` are off.

    Keyed by the CONSTRAINT, not by ``RI_ConstraintTrigger_c_<oid>``: those
    names are OIDs, so a rehearsal clone (``pg_dump`` recreates the key with
    fresh, ENABLED triggers) derived a different plan and every rehearsal of
    it failed as "the database has MOVED". ``schema:plan --rehearse`` leaves
    this kind out of the clone's artifact for the same reason it leaves owed
    backfills out: the clone cannot owe it.

    Postgres keeps such a key marked VALID while it enforced nothing, and
    switching its triggers back on re-checks nothing. Rows written meanwhile
    (a membership pointing at a deleted workspace) would then sit under a key
    every gate calls enforced, so the preflight refuses until they are
    repaired — the same question ``VALIDATE CONSTRAINT`` asks of a new key.
    """
    names = [name for _, name, _ in sorted(members)]
    parsed = _parsed_foreign_key(definition or "") if constrained else None
    return Operation(
        kind="enforce_foreign_key",
        table=table,
        key=f"{table}:{constraint}:enforce",
        forward_sql=_switch(table, members, partitioned, enable=True),
        reverse_sql=_switch(table, members, partitioned, enable=False),
        safety=LOCKING,
        reason=(
            f"FOREIGN KEY {constraint} is not enforced: its trigger(s) on "
            f"{', '.join(_relations(members))} "
            f"({', '.join(names)}) are {_off(members[0][2])} in the database"
        ),
        preflight_sql=_foreign_key_preflight(constrained, parsed) if parsed else None,
        preflight_failure=(
            f"{constrained} holds rows with no {parsed['on']} parent for {constraint}, "
            "written while the key was off — repair them first: switching the key "
            "back on does not re-check rows, and Postgres still calls it VALID"
            if parsed
            else None
        ),
        notes=(
            "a FOREIGN KEY's internal triggers can only be switched by a superuser role",
        ),
    )


__all__ = ["disabled_triggers"]
