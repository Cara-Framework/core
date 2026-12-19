"""A decimal has two widths, and the gates must compare both.

A model moved from ``decimal(12,4)`` to ``decimal(12,2)`` allows 10 integer
digits; the live ``numeric(12,4)`` still holds 8. Total precision is equal and
the live scale is wider, so ``schema:check`` compared scale, then precision,
and printed nothing; ``schema:plan`` derived nothing and refused nothing. The
deploy gate stayed green while every write of 1e8 or more overflowed.

Both gates now compare the integer digits (precision - scale) on their own.
The planner refuses by name whenever the ALTER to the declared type would
narrow the OTHER width — re-round stored decimals, or reject stored values —
instead of deriving a lossy statement or a silently empty plan.
"""

from __future__ import annotations

from cara.commands.core._SchemaColumnDiff import _SCHEMA_COLUMN_DIFF
from cara.schema import LiveSchema, declared_columns, plan


def _model(precision, scale):
    return {
        "table": "invoice",
        "has_fields_method": True,
        "fields": {
            "id": {"type": "big_increments", "params": {}},
            "amount": {
                "type": "decimal",
                "params": {"precision": precision, "scale": scale, "nullable": False},
            },
        },
        "indexes": [],
    }


def _live_column(precision, scale):
    return {
        "data_type": "numeric",
        "is_nullable": False,
        "max_length": None,
        "numeric_precision": precision,
        "numeric_scale": scale,
    }


def _live(precision, scale):
    return LiveSchema(
        tables={
            "invoice": {
                "id": {"data_type": "bigint", "is_nullable": False, "max_length": None},
                "amount": _live_column(precision, scale),
            }
        },
        checks={},
        indexes={},
        constraint_indexes={},
        relation_kinds={"invoice": "BASE TABLE"},
    )


def _check(declared_width, live_width):
    declared = declared_columns(_model(*declared_width))["amount"]
    return _SCHEMA_COLUMN_DIFF.diff_column(
        "invoice", "amount", declared, _live_column(*live_width)
    )


def test_check_flags_a_live_column_with_fewer_integer_digits_than_the_model():
    issues = _check((12, 2), (12, 4))

    assert len(issues) == 1, issues
    assert "NARROWER than declared" in issues[0]
    assert "holds 8 integer digits, the model allows 10" in issues[0]


def test_check_flags_both_widths_when_both_are_short():
    issues = _check((14, 6), (10, 4))

    assert len(issues) == 2, issues
    assert "rounded to the live scale" in issues[0]
    assert "holds 6 integer digits, the model allows 8" in issues[1]


def test_check_stays_silent_when_the_live_column_is_wider_in_both_widths():
    assert _check((12, 2), (20, 4)) == []


def test_plan_refuses_an_alter_that_would_re_round_the_stored_decimals():
    operations, refusals, _ = plan([_model(12, 2)], _live(12, 4))

    assert operations == []
    assert len(refusals) == 1, refusals
    assert refusals[0].startswith("invoice.amount: ")
    assert "holds 8 integer digits and 4 decimals" in refusals[0]
    assert "re-round every stored value to 2 decimals" in refusals[0]
    assert "declare decimal(14,4), which holds both" in refusals[0]


def test_plan_no_longer_derives_an_alter_that_drops_live_scale():
    """numeric(10,4) under decimal(12,2): precision grew, so the planner used to
    call it a widening and ALTER to NUMERIC(12,2), rounding every stored
    value to two decimals."""
    operations, refusals, _ = plan([_model(12, 2)], _live(10, 4))

    assert not [op for op in operations if op.kind == "widen_column"]
    assert len(refusals) == 1
    assert "re-round every stored value to 2 decimals" in refusals[0]


def test_plan_refuses_more_scale_at_the_cost_of_integer_digits():
    operations, refusals, _ = plan([_model(6, 5)], _live(6, 2))

    assert operations == []
    assert len(refusals) == 1
    assert "reject stored values with more than 1 integer digits" in refusals[0]


def test_plan_widens_when_the_declared_type_narrows_neither_width():
    operations, refusals, _ = plan([_model(14, 2)], _live(12, 2))

    assert refusals == []
    assert [op.kind for op in operations] == ["widen_column"]
    assert "TYPE NUMERIC(14,2)" in operations[0].forward_sql
