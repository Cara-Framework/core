"""Partitioning drift: a live table's partitioning against its model's ``__partition__``.

``LiveSchema`` hides every partition behind its parent, so the column, index
and orphan rules see one table. What they cannot see is the storage itself —
whether the parent is partitioned the way the model says, into exactly the
declared partitions. This module answers that, once, for ``schema:check``
(reported as drift) and ``schema:plan`` (a refusal: repartitioning an
existing table is a rebuild, never a derivable statement).

The partitions' storage PARAMETERS are the part that is a statement:
:func:`partition_storage` derives it, and both commands read it from there.

It also names the one planner limit partitioning brings: Postgres refuses
``CREATE INDEX CONCURRENTLY`` / ``DROP INDEX CONCURRENTLY`` on a partitioned
parent, and the planner's index operations are built concurrently. An index
change on a deployed partitioned table is therefore refused with that reason
instead of planned into a statement the server rejects.
"""

from __future__ import annotations

from cara.eloquent import partitioning_from_declaration
from cara.exceptions import PartitionDeclarationError
from cara.schema.EntryStatements import runs_concurrently
from cara.schema.LiveSchema import LiveSchema, sql_literal
from cara.schema.Operation import ADDITIVE, Operation


def partition_drift(model: dict, table: str, live: LiveSchema) -> list[str]:
    """Human-readable differences; empty when storage matches the model."""
    try:
        spec = partitioning_from_declaration(model.get("partition"))
    except PartitionDeclarationError as exc:
        return [f"__partition__ is invalid: {exc}"]
    actual = (live.partitioning or {}).get(table)

    if spec is None:
        if actual is None:
            return []
        return [
            f"table is partitioned in the database ({actual.get('key')}) but the "
            f"model declares no __partition__"
        ]
    if actual is None:
        return [
            f"model declares {spec.key_definition()} partitioning into "
            f"{spec.partitions} partitions, but the database table is not partitioned"
        ]

    issues: list[str] = []
    if actual.get("key") != spec.key_definition():
        issues.append(
            f"partition key in database is {actual.get('key')}, model declares "
            f"{spec.key_definition()}"
        )
    declared = spec.children(table)
    present = actual.get("children") or {}
    for name in sorted(set(declared) - set(present)):
        issues.append(f"partition '{name}' declared but MISSING in database")
    for name in sorted(set(present) - set(declared)):
        issues.append(
            f"partition '{name}' ({present[name]}) present in database but NOT "
            f"declared by __partition__"
        )
    for name in sorted(set(declared) & set(present)):
        if declared[name] != present[name]:
            issues.append(
                f"partition '{name}' bound is {present[name]}, model declares "
                f"{declared[name]}"
            )
    return issues


def partition_storage(model: dict, table: str, live: LiveSchema) -> list[Operation]:
    """The one operation that gives every partition the storage parameters the
    model declares, and takes away the ones it does not; none when they match.

    A partition the declaration and the database do not share is left to
    :func:`partition_drift`. The lock (SHARE UPDATE EXCLUSIVE) stops no reader
    and no writer.
    """
    try:
        spec = partitioning_from_declaration(model.get("partition"))
    except PartitionDeclarationError:
        return []
    actual = (live.partitioning or {}).get(table)
    if spec is None or actual is None:
        return []
    declared = spec.storage_options()
    present = actual.get("storage") or {}
    differing = {
        child: present.get(child) or {}
        for child in spec.children(table)
        if child in actual["children"] and (present.get(child) or {}) != declared
    }
    if not differing:
        return []
    first, *others = differing
    where = f"partition '{first}'"
    if others:
        where += f" and {len(others)} more"
    return [
        Operation(
            kind="set_partition_storage",
            table=table,
            key=f"{table}:partition_storage",
            forward_sql="; ".join(
                _storage_sql(child, options, declared)
                for child, options in differing.items()
            ),
            reverse_sql="; ".join(
                _storage_sql(child, declared, options)
                for child, options in differing.items()
            ),
            safety=ADDITIVE,
            reason=(
                f"storage parameters of {where} are {_spelled(differing[first])}, "
                f"model declares {_spelled(declared)}"
            ),
            notes=("SHARE UPDATE EXCLUSIVE on each partition: nobody waits",),
        )
    ]


def _storage_sql(child: str, was: dict[str, str], becomes: dict[str, str]) -> str:
    """``ALTER TABLE`` from one partition's parameters to the others."""
    values = ", ".join(
        f"{name} = '{sql_literal(value)}'"
        for name, value in becomes.items()
        if was.get(name) != value
    )
    gone = ", ".join(name for name in was if name not in becomes)
    actions = [f"SET ({values})"] if values else []
    if gone:
        actions.append(f"RESET ({gone})")
    return f'ALTER TABLE "{child}" {", ".join(actions)}'


def _spelled(options: dict[str, str]) -> str:
    return ", ".join(f"{name}={value}" for name, value in options.items()) or "none"


def partition_refusals(planned, live: LiveSchema, operations, refusals: list[str]):
    """The plan's operations minus what a partitioned table refuses.

    Two refusals, appended to ``refusals`` so the plan reads as incomplete:
    a deployed table whose partitioning differs from its model (a rebuild —
    new table, copy, swap — is never a statement derived from a diff), and an
    index operation built ``CONCURRENTLY`` on a partitioned parent, which
    Postgres rejects (it needs a per-partition build and ``ATTACH``).
    """
    for model in planned:
        table = model["table"]
        if table in live.tables:
            refusals.extend(
                f"{table}: {issue} — repartitioning is a rebuild, not a plan step"
                for issue in partition_drift(model, table, live)
            )
    kept = []
    for operation in operations:
        if refuses_concurrent_build(operation.table, operation.forward_sql, live):
            refusals.append(
                f"{operation.key}: {operation.kind} on partitioned table "
                f"'{operation.table}' needs a per-partition build and ATTACH, "
                f"which the planner does not derive"
            )
        else:
            kept.append(operation)
    return kept


def is_partitioned(table: str, live: LiveSchema) -> bool:
    """Whether the deployed ``table`` is a partitioned parent."""
    return table in (live.partitioning or {})


def refuses_concurrent_build(table: str, forward_sql: str | None, live) -> bool:
    """A concurrent index statement on a deployed partitioned parent."""
    return is_partitioned(table, live) and runs_concurrently(forward_sql)


__all__ = [
    "is_partitioned",
    "partition_drift",
    "partition_refusals",
    "partition_storage",
    "refuses_concurrent_build",
]
