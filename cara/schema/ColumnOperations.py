"""One column's operations: the ADD of a declared column, the ALTER of a live one.

Split out of ``Planner``, which walks the tables and composes what each
module answers. Column planning compares two descriptions of the same thing —
a declared column and a live column — and its risk is emitting the wrong
statement: an ADD whose NOT NULL the existing rows violate, a DEFAULT that
silently differs, a type change whose USING clause would guess at the data.
Every derivation here either states one safe statement (with its reverse) or
refuses by name with ``SchemaPlanRefused``.
"""

from __future__ import annotations

from cara.exceptions import SchemaPlanRefused
from cara.schema.Defaults import declared_default_sql, defaults_match, live_default_sql
from cara.schema.LiveColumnType import live_type_sql
from cara.schema.NullableBackfill import (
    batched_backfill,
    fills_nullable,
    refuse_partial_fill,
)
from cara.schema.Operation import ADDITIVE, LOCKING, Operation
from cara.schema.Vocabulary import (
    DB_INT_RANK,
    DB_TYPE_CATEGORY,
    MODEL_INT_RANK,
    MODEL_TYPE_CATEGORY,
    postgres_type,
)

#: Text-family model types with no length bound — widening a bounded live
#: column to one of these is always safe for the data.
_UNBOUNDED_TEXT_TYPES = frozenset({"text", "tiny_text", "long_text"})


def add_column(table: str, name: str, columns: dict[str, dict]) -> list[Operation]:
    declared = columns[name]
    if declared["type"] == "__raw__":
        raise SchemaPlanRefused(
            "declared through raw __indexes__ SQL — apply that entry's own "
            "statement rather than a generated ADD COLUMN"
        )

    type_sql = postgres_type(declared["type"], declared.get("params"))
    if type_sql is None:
        raise SchemaPlanRefused(
            f"no PostgreSQL mapping for model type '{declared['type']}'"
        )

    params = declared.get("params") or {}
    default = declared_default_sql(params)
    added = f'ALTER TABLE "{table}" ADD COLUMN "{name}" {type_sql} NULL'
    reverse = f'ALTER TABLE "{table}" DROP COLUMN "{name}"'

    if declared["nullable"]:
        add = Operation(
            kind="add_column",
            table=table,
            key=f"{table}.{name}",
            # The declared default rides on the ADD, so existing rows get
            # it the way a hand-written migration would give it to them —
            # in place, without a rewrite, for a constant or now().
            forward_sql=added if default is None else f"{added} DEFAULT {default}",
            reverse_sql=reverse,
            safety=ADDITIVE,
            reason="nullable column declared by the model",
            # The column comes back empty; anything written into it since
            # the add is gone.
            restores_data=False,
        )
        if fills_nullable(declared):
            return [add, batched_backfill(table, name, columns)]
        return [add]

    refuse_partial_fill(params)
    backfill = params.get("backfill_from")
    if default is None and backfill is None:
        raise SchemaPlanRefused(
            "NOT NULL with no default and no backfill_from — an existing table "
            "has rows that would violate it. Declare .backfill_from(<sql>) on "
            "the field when the value comes from the row itself, give it a "
            "constant default, or add it nullable and tighten in a later "
            "deploy (expand/contract)"
        )

    if backfill is None:
        # A declared default is never volatile (``declared_default_sql``), so
        # since PostgreSQL 11 this ADD rewrites nothing: 179 ms on 843,530
        # queue_job_delivery rows, where add-nullable → one UPDATE → SET NOT
        # NULL wrote 2.2 GB of WAL and outran the statement budget.
        not_null = f'ALTER TABLE "{table}" ADD COLUMN "{name}" {type_sql} NOT NULL'
        return [
            Operation(
                kind="add_column",
                table=table,
                key=f"{table}.{name}",
                forward_sql=f"{not_null} DEFAULT {default}",
                reverse_sql=reverse,
                safety=ADDITIVE,
                reason="NOT NULL with a constant default: metadata-only add",
                restores_data=False,
            )
        ]

    # ``backfill_from``: add nullable → fill → tighten, because the existing
    # rows need a value computed from themselves, which no DEFAULT can give.
    #
    # A declared default lands in step 1 as a SET DEFAULT subcommand, so every
    # writer gets it the moment the column exists — never as the ADD's own
    # DEFAULT, which would fill the existing rows and leave the backfill (the
    # more specific statement: what EXISTING rows get) nothing to do.
    return [
        Operation(
            kind="add_column",
            table=table,
            key=f"{table}.{name}",
            forward_sql=(
                added
                if default is None
                else f'{added}, ALTER COLUMN "{name}" SET DEFAULT {default}'
            ),
            reverse_sql=reverse,
            safety=ADDITIVE,
            reason="step 1/3 of a NOT NULL addition: add it nullable",
            restores_data=False,
        ),
        _backfill_column(
            table,
            name,
            backfill,
            reason="step 2/3: fill existing rows from the declared backfill",
        ),
        _set_not_null(
            table,
            name,
            reason="step 3/3: tighten to NOT NULL",
            preflight_failure=(
                f"{table}.{name} still has NULL rows — the backfill above did "
                f"not cover them"
            ),
        ),
    ]


def _backfill_column(table: str, name: str, fill: str, reason: str) -> Operation:
    return Operation(
        kind="backfill_column",
        table=table,
        key=f"{table}.{name}:backfill",
        forward_sql=f'UPDATE "{table}" SET "{name}" = {fill} WHERE "{name}" IS NULL',
        reverse_sql=None,
        safety=LOCKING,
        reason=reason,
        restores_data=False,
        notes=("rewrites every existing row; batch it by hand on a large table",),
    )


def _set_not_null(
    table: str, name: str, reason: str, preflight_failure: str
) -> Operation:
    return Operation(
        kind="set_not_null",
        table=table,
        key=f"{table}.{name}:not_null",
        forward_sql=f'ALTER TABLE "{table}" ALTER COLUMN "{name}" SET NOT NULL',
        reverse_sql=f'ALTER TABLE "{table}" ALTER COLUMN "{name}" DROP NOT NULL',
        safety=LOCKING,
        reason=reason,
        preflight_sql=f'SELECT 1 FROM "{table}" WHERE "{name}" IS NULL LIMIT 1',
        preflight_failure=preflight_failure,
        notes=("takes an ACCESS EXCLUSIVE lock for a full scan",),
    )


def _set_default(
    table: str, name: str, declared: str | None, live: str | None
) -> Operation:
    """Move the live DEFAULT to the declared one (or drop it).

    Metadata only: stored rows keep their values, and only rows inserted from
    now on see the change — which is why it is additive. The reverse is the
    server's own spelling of the previous default, so it restores it exactly.
    """
    column = f'ALTER TABLE "{table}" ALTER COLUMN "{name}"'
    return Operation(
        kind="set_default" if declared is not None else "drop_default",
        table=table,
        key=f"{table}.{name}:default",
        forward_sql=(
            f"{column} SET DEFAULT {declared}"
            if declared is not None
            else f"{column} DROP DEFAULT"
        ),
        reverse_sql=(
            f"{column} SET DEFAULT {live}"
            if live is not None
            else f"{column} DROP DEFAULT"
        ),
        safety=ADDITIVE,
        reason=(
            f"model declares DEFAULT {declared}, the database has "
            f"{live if live is not None else 'none'}"
            if declared is not None
            else f"model declares no DEFAULT, the database has {live}"
        ),
    )


def alter_column(table: str, name: str, declared: dict, live: dict) -> list[Operation]:
    """Only the differences that are safe to state as one statement."""
    if declared["type"] == "__raw__" or declared["nullable"] is None:
        return []

    operations: list[Operation] = []
    params = declared.get("params") or {}
    default = declared_default_sql(params)

    # Compared on every column, not only on new ones: a DEFAULT the database
    # lost (an interrupted NOT NULL recipe, a hand-written ALTER) or one the
    # model changed is invisible otherwise, and every INSERT that omits the
    # column quietly disagrees with a from-zero database.
    if not defaults_match(default, live_default_sql(live.get("default"))):
        operations.append(_set_default(table, name, default, live.get("default")))

    if declared["nullable"] and not live["is_nullable"]:
        operations.append(
            Operation(
                kind="drop_not_null",
                table=table,
                key=f"{table}.{name}:null",
                forward_sql=(
                    f'ALTER TABLE "{table}" ALTER COLUMN "{name}" DROP NOT NULL'
                ),
                reverse_sql=f'ALTER TABLE "{table}" ALTER COLUMN "{name}" SET NOT NULL',
                safety=ADDITIVE,
                reason="model relaxed the column to nullable",
                # The reverse fails once a NULL is written, so it is not a
                # lossless undo; rollback also preflights it before starting.
                restores_data=False,
            )
        )
    elif not declared["nullable"] and live["is_nullable"]:
        # The model already says what a NULL row must become — its
        # ``backfill_from``, else its default — so the fill is derived here
        # exactly as the NOT NULL recipe derives it. That is also what makes
        # the recipe resumable: interrupted after step 1, the re-derived plan
        # is this branch, and it still carries the backfill.
        refuse_partial_fill(params)
        backfill = params.get("backfill_from")
        fill = backfill if backfill is not None else default
        if fill is not None:
            operations.append(
                _backfill_column(
                    table,
                    name,
                    fill,
                    reason=(
                        "fill the NULL rows from the declared backfill"
                        if backfill is not None
                        else "fill the NULL rows with the declared default"
                    ),
                )
            )
        operations.append(
            _set_not_null(
                table,
                name,
                reason="model tightened the column to NOT NULL",
                preflight_failure=(
                    f"{table}.{name} still has NULL rows — the backfill above "
                    f"did not cover them"
                    if fill is not None
                    else f"{table}.{name} still has NULL rows — SET NOT NULL "
                    f"will fail. Declare .backfill_from(<sql>) or a default on "
                    f"the field, or backfill them first, in its own deploy"
                ),
            )
        )

    model_category = MODEL_TYPE_CATEGORY.get(declared["type"])
    db_category = DB_TYPE_CATEGORY.get(live["data_type"])

    # WIDENING only. Every other type change is a rewrite whose correctness
    # depends on the data, and guessing a USING clause is exactly the kind of
    # help that corrupts a column.
    if model_category == db_category == "integer":
        model_rank = MODEL_INT_RANK.get(declared["type"])
        db_rank = DB_INT_RANK.get(live["data_type"])
        if model_rank and db_rank and model_rank > db_rank:
            type_sql = postgres_type(declared["type"], declared.get("params"))
            operations.append(
                Operation(
                    kind="widen_column",
                    table=table,
                    key=f"{table}.{name}:type",
                    forward_sql=(
                        f'ALTER TABLE "{table}" ALTER COLUMN "{name}" TYPE {type_sql}'
                    ),
                    # Narrowing back can fail on values that now exceed the
                    # old range, so the reverse is offered but not promised.
                    reverse_sql=(
                        f'ALTER TABLE "{table}" ALTER COLUMN "{name}" TYPE '
                        f"{live['data_type'].upper()}"
                    ),
                    safety=LOCKING,
                    reason=f"model widened {live['data_type']} → {declared['type']}",
                    restores_data=False,
                    notes=("rewrites the table; the reverse fails on out-of-range rows",),
                )
            )
    elif model_category == db_category == "text":
        # The bounded→bounded widening (varchar(n) → varchar(m>n)) is derived
        # by the ``:length`` block below. This branch covers the case that
        # block cannot: the model dropping the bound entirely (``text`` over
        # a live varchar(n)) — the shape a ``__renamed_from__`` rename leaves
        # behind when the split column widened its type. Narrowing stays the
        # operator's decision, mirroring the integer rule: a live column wider
        # than declared is deliberately not drift (``schema:check`` is silent
        # about it), and deriving a lossy statement would be worse than
        # deriving nothing.
        widens = (
            declared["type"] in _UNBOUNDED_TEXT_TYPES
            and live.get("max_length") is not None
        )
        if widens:
            type_sql = postgres_type(declared["type"], declared.get("params"))
            operations.append(
                Operation(
                    kind="widen_column",
                    table=table,
                    key=f"{table}.{name}:type",
                    forward_sql=(
                        f'ALTER TABLE "{table}" ALTER COLUMN "{name}" TYPE {type_sql}'
                    ),
                    # Narrowing back can fail on values that now exceed the
                    # old bound, so the reverse is offered but not promised.
                    reverse_sql=(
                        f'ALTER TABLE "{table}" ALTER COLUMN "{name}" TYPE '
                        f"{live_type_sql(live)}"
                    ),
                    safety=LOCKING,
                    reason=(
                        f"model widened {live_type_sql(live)} → "
                        f"{type_sql} — the live bound rejects writes the "
                        "model allows"
                    ),
                    restores_data=False,
                    notes=(
                        "varchar widening is metadata-only in Postgres — a "
                        "brief ACCESS EXCLUSIVE lock, no rewrite; the reverse "
                        "fails on rows longer than the old bound",
                    ),
                )
            )
    elif model_category == db_category == "numeric":
        # A model that widened a decimal (more scale for a proration factor,
        # more precision for money) must reach the deployed column, or every
        # write is silently rounded — and where a CHECK re-derives a value
        # from the stored column, the row is rejected outright. Widening only,
        # mirroring the integer rule: narrowing loses digits and stays the
        # operator's decision.
        #
        # A decimal is two widths — scale and integer digits (precision -
        # scale) — and ``schema:check`` flags each on its own. The ALTER to
        # the declared type is derived only when it narrows NEITHER: a model
        # that wants more integer digits but fewer decimals than the live
        # column (decimal(12,2) over numeric(12,4)) would have every stored
        # value re-rounded by that ALTER, and the reverse (more decimals,
        # fewer integer digits) would reject stored values. Those are refused
        # by name, never planned and never left as a silently empty plan
        # under a red gate.
        params = declared.get("params") or {}
        declared_precision = params.get("precision")
        declared_scale = params.get("scale")
        live_precision = live.get("numeric_precision")
        live_scale = live.get("numeric_scale")
        widens = False
        if (
            declared_precision is not None
            and declared_scale is not None
            and live_precision is not None
            and live_scale is not None
        ):
            declared_digits = int(declared_precision) - int(declared_scale)
            live_digits = int(live_precision) - int(live_scale)
            scale_short = int(declared_scale) > int(live_scale)
            digits_short = declared_digits > live_digits
            if scale_short or digits_short:
                if scale_short and declared_digits < live_digits:
                    loss = (
                        f"reject stored values with more than {declared_digits} "
                        "integer digits"
                    )
                elif digits_short and int(declared_scale) < int(live_scale):
                    loss = f"re-round every stored value to {declared_scale} decimals"
                else:
                    loss = None
                if loss is not None:
                    holds_both_scale = max(int(declared_scale), int(live_scale))
                    holds_both = (
                        f"decimal({max(declared_digits, live_digits) + holds_both_scale},"
                        f"{holds_both_scale})"
                    )
                    raise SchemaPlanRefused(
                        f"live numeric({live_precision},{live_scale}) holds "
                        f"{live_digits} integer digits and {live_scale} decimals; "
                        f"the model declares {declared['type']}({declared_precision},"
                        f"{declared_scale}) — {declared_digits} and {declared_scale}. "
                        f"Altering to the declared type would {loss}; declare "
                        f"{holds_both}, which holds both, or change the column "
                        "by hand in its own deploy"
                    )
                widens = True
        if widens:
            type_sql = postgres_type(declared["type"], params)
            operations.append(
                Operation(
                    kind="widen_column",
                    table=table,
                    key=f"{table}.{name}:type",
                    forward_sql=(
                        f'ALTER TABLE "{table}" ALTER COLUMN "{name}" TYPE {type_sql}'
                    ),
                    reverse_sql=(
                        f'ALTER TABLE "{table}" ALTER COLUMN "{name}" TYPE '
                        f"NUMERIC({live_precision},{live_scale})"
                    ),
                    safety=LOCKING,
                    reason=(
                        f"model widened numeric({live_precision},{live_scale}) → "
                        f"{type_sql} — the live column silently rounds every write"
                    ),
                    restores_data=False,
                    notes=(
                        "rewrites the table; the reverse re-rounds every value "
                        "and cannot restore the digits it drops",
                    ),
                )
            )
    elif model_category and db_category and model_category != db_category:
        raise SchemaPlanRefused(
            f"type change {live['data_type']} → {declared['type']} is a rewrite "
            "whose USING clause depends on the data; write it as an explicit "
            "expand/contract instead"
        )

    if model_category == db_category == "text":
        live_max = live.get("max_length")
        declared_len = declared.get("length")
        if (
            live_max is not None
            and declared_len is not None
            and int(declared_len) > int(live_max)
        ):
            operations.append(
                Operation(
                    kind="widen_column",
                    table=table,
                    key=f"{table}.{name}:length",
                    forward_sql=(
                        f'ALTER TABLE "{table}" ALTER COLUMN "{name}" TYPE '
                        f"VARCHAR({declared_len})"
                    ),
                    reverse_sql=(
                        f'ALTER TABLE "{table}" ALTER COLUMN "{name}" TYPE '
                        f"VARCHAR({live_max})"
                    ),
                    safety=LOCKING,
                    reason=(
                        f"model widened varchar({live_max}) → varchar({declared_len})"
                    ),
                    restores_data=False,
                    notes=("the reverse truncates and will fail on longer values",),
                )
            )

    return operations


__all__ = ["add_column", "alter_column"]
