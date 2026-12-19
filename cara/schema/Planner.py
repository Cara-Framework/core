"""Turn the model↔deployed-database difference into ordered operations.

This is evolve mode's core claim in one function: what a hand-written forward
migration would have said can be DERIVED, because the models already say what
the schema should be and the database already says what it is.

Three rules keep the derivation honest:

* **A rename is declared, never inferred.** A column that vanished from the
  models and one that appeared are indistinguishable from a diff — every
  autogenerating tool in this space emits DROP + ADD for them, which throws
  the data away. A model states ``__renamed_from__ = {"new": "old"}``, and
  only then does the planner emit ``RENAME COLUMN``. Undeclared, it refuses
  to guess: the DROP is reported as destructive and the ADD as additive, and
  a human decides.

* **Nothing is invented.** A type with no entry in the vocabulary's
  ``POSTGRES_TYPE_SQL``, a NOT NULL column with no default on a populated
  table, a raw ``__indexes__`` column — each produces a REFUSAL carrying the
  reason, not a best-effort statement. A plan that quietly guesses is the
  thing this replaces.

* **A NOT NULL column costs what its fill costs.** With a constant default it
  is one metadata-only ``ADD COLUMN ... NOT NULL DEFAULT`` (PostgreSQL 11+),
  additive on any table size. ``backfill_from`` gives each row its own value:
  add nullable → backfill → set not null, classed ``locking``. Neither: refused.
"""

from __future__ import annotations

from cara.exceptions import SchemaPlanRefused
from cara.schema.ColumnOperations import add_column, alter_column
from cara.schema.ConstraintDrift import (
    changed_checks,
    orphaned_unique_constraints,
    raw_foreign_keys,
)
from cara.schema.IndexDrift import changed_indexes
from cara.schema.LiveColumnType import readd_column_sql
from cara.schema.LiveSchema import LiveSchema, declared_columns
from cara.schema.NamedDdlBodies import changed_routines
from cara.schema.NullableBackfill import batched_backfill, fills_nullable
from cara.schema.Objects import (
    declared_foreign_keys,
    missing_checks,
    missing_foreign_keys,
    missing_indexes,
    orphaned_checks,
    orphaned_indexes,
)
from cara.schema.Operation import (
    ADDITIVE,
    DESTRUCTIVE,
    LEDGER_TABLE,
    RUN_MIGRATION_PREFIX,
    Operation,
    sort_operations,
)
from cara.schema.OrphanedTables import orphaned_tables
from cara.schema.PartitionDrift import partition_refusals


def plan(
    models: list[dict],
    live: LiveSchema,
    owed_backfills: frozenset[str] = frozenset(),
) -> tuple[list[Operation], list[str], list[str]]:
    """Operations to move ``live`` to what ``models`` declare, plus findings.

    ``owed_backfills`` names the ``table.column`` keys the ledger shows added
    and not yet filled. A nullable column's fill cannot be derived from the
    schema, where NULL is a legal state and the column already exists, so an
    apply stopped between the two would otherwise lose the fill for good.

    Returns ``(operations, refusals, notices)``, three different things:
    * **operations** — what apply will run.
    * **refusals** — a difference with no derivable statement. A non-empty
      list means the plan is INCOMPLETE, and apply must not run it as if it
      were the whole story, which is why these are returned rather than logged.
    * **notices** — something a human should see that is NOT an operation:
      an orphaned TABLE may be an extension's or the tracker's, and a DROP
      derived from a guess is unforgivable at that scale. Partitions of a
      partitioned parent are hidden by ``LiveSchema`` and refused against
      ``__partition__`` (``PartitionDrift.partition_refusals``).
    """
    operations: list[Operation] = []
    refusals: list[str] = []
    notices: list[str] = []

    planned = [
        model
        for model in models
        if model.get("has_fields_method") and model.get("table") and model.get("fields")
    ]

    for model in sorted(planned, key=lambda m: m["table"]):
        table = model["table"]
        declared = declared_columns(model)
        if not declared:
            continue

        live_columns = live.tables.get(table)
        if live_columns is None:
            # A table absent from the database is created by RUNNING its
            # generated migration, not by a CREATE TABLE rebuilt here — that
            # would be a second renderer of the same model, and the two would
            # drift. ``forward_sql`` names the file so apply can execute it and
            # the ledger records which artifact ran.
            operations.append(
                Operation(
                    kind="create_table",
                    table=table,
                    key=table,
                    forward_sql=f"{RUN_MIGRATION_PREFIX}create_{table}_table",
                    # The ledger cannot reverse its own creation: dropping it
                    # takes the record of every other reverse with it.
                    reverse_sql=(
                        None
                        if table == LEDGER_TABLE
                        else f'DROP TABLE IF EXISTS "{table}"'
                    ),
                    safety=ADDITIVE,
                    reason="table declared by a model but absent from the database",
                    # The table goes away with every row written into it
                    # since the create.
                    restores_data=False,
                    notes=(
                        "runs the generated create_<table>_table migration; its "
                        "own DDL, not a re-render",
                    ),
                )
            )
            continue

        renames = _declared_renames(model)
        for new_name, old_name in sorted(renames.items()):
            if old_name in live_columns and new_name not in live_columns:
                operations.append(
                    Operation(
                        kind="rename_column",
                        table=table,
                        key=f"{table}.{new_name}",
                        forward_sql=(
                            f'ALTER TABLE "{table}" '
                            f'RENAME COLUMN "{old_name}" TO "{new_name}"'
                        ),
                        reverse_sql=(
                            f'ALTER TABLE "{table}" '
                            f'RENAME COLUMN "{new_name}" TO "{old_name}"'
                        ),
                        safety=ADDITIVE,
                        reason=(
                            f"model declares __renamed_from__: {old_name} → {new_name}"
                        ),
                    )
                )
                # The renamed column is then compared to its DECLARED shape. A
                # rename that stopped at the name left ``zip3`` varchar(3)
                # under ``postal_prefix`` string(10): a 4-character prefix
                # failed to write until somebody ran a second plan.
                if new_name in declared:
                    try:
                        operations.extend(
                            alter_column(
                                table,
                                new_name,
                                declared[new_name],
                                live_columns[old_name],
                            )
                        )
                    except SchemaPlanRefused as refusal:
                        refusals.append(f"{table}.{new_name}: {refusal}")

        renamed_away = {old for new, old in renames.items() if old in live_columns}
        # A rename target whose old column this database never had is a plain ADD.
        renamed_now = {
            new: old
            for new, old in renames.items()
            if old in live_columns and new not in live_columns
        }
        added_now = set(declared) - set(live_columns) - set(renamed_now)

        for name in sorted(added_now):
            try:
                operations.extend(add_column(table, name, declared))
            except SchemaPlanRefused as refusal:
                refusals.append(f"{table}.{name}: {refusal}")

        for name in sorted(set(live_columns) - set(declared) - renamed_away):
            operations.append(
                Operation(
                    kind="drop_column",
                    table=table,
                    key=f"{table}.{name}",
                    forward_sql=f'ALTER TABLE "{table}" DROP COLUMN "{name}"',
                    # Structurally reversible, semantically not: re-adding the
                    # column brings back an empty column, never its values.
                    reverse_sql=readd_column_sql(table, name, live_columns[name]),
                    safety=DESTRUCTIVE,
                    reason="column present in the database, absent from the model",
                    restores_data=False,
                    notes=(
                        "if this is a rename, declare __renamed_from__ on the model "
                        "and re-plan — the rename keeps the data",
                    ),
                )
            )

        for name in sorted(set(declared) & set(live_columns)):
            try:
                operations.extend(
                    alter_column(table, name, declared[name], live_columns[name])
                )
                if f"{table}.{name}" in owed_backfills and fills_nullable(declared[name]):
                    operations.append(batched_backfill(table, name, declared))
            except SchemaPlanRefused as refusal:
                refusals.append(f"{table}.{name}: {refusal}")

        try:
            operations.extend(missing_indexes(model, table, live))
        except SchemaPlanRefused as refusal:
            refusals.append(str(refusal))
        operations.extend(orphaned_indexes(model, table, live))
        # An index the database has by name but not as declared (or INVALID):
        # a name comparison calls it done, so it is diffed by definition.
        try:
            operations.extend(changed_indexes(model, table, live))
        except SchemaPlanRefused as refusal:
            refusals.append(str(refusal))
        operations.extend(orphaned_unique_constraints(model, table, live))
        operations.extend(missing_checks(model, table, live))
        # Columns this plan adds or renames: a declared CHECK naming one is
        # never called unchanged just because the probe could not spell it.
        operations.extend(changed_checks(model, table, live, renamed_now, added_now))
        operations.extend(orphaned_checks(model, table, live))
        # A trigger or function whose BODY changed under its name.
        operations.extend(changed_routines(model, table, live))
        # Foreign keys, missing direction only: an EXTRA live key is not the
        # model's business, and dropping one on a guess is how referential
        # integrity disappears quietly.
        operations.extend(missing_foreign_keys(model, table, live))

    notices.extend(orphaned_tables({m["table"] for m in planned}, live))
    operations = partition_refusals(planned, live, operations, refusals)

    return sort_operations(operations, _references(planned)), refusals, notices


def _references(models: list[dict]) -> dict[str, set[str]]:
    """Each table's FOREIGN KEY targets — the order new tables are created in."""
    return {
        model["table"]: {
            key["on"]
            for key in [
                *declared_foreign_keys(model, model["table"]),
                *raw_foreign_keys(model),
            ]
        }
        for model in models
    }


# ── helpers ─────────────────────────────────────────────────────────────────


def _declared_renames(model: dict) -> dict[str, str]:
    renames = model.get("renamed_from") or {}
    return {str(new): str(old) for new, old in renames.items()}


__all__ = ["plan"]
