"""An expression Python defines as ``bool`` is published as ``boolean``.

A comparison (every operator, chains included) and ``not <expr>`` always
evaluate to ``True`` / ``False``, whatever their operands are, so the inference
can say ``boolean`` without seeing those operands. It typed neither, and a
resource key written as ``second_factor != User.SECOND_FACTOR_NONE``
(Synkronus: ``AdminUserDirectoryResource.two_factor_enabled``, cold hunt
2026-12-19) was published as ``{}`` — a client generator read "any".

``a and b`` / ``a or b`` are NOT booleans: Python returns one of the operands,
so they stay described by their operands.
"""

from __future__ import annotations

import ast

import pytest

from cara.openapi import infer_value_schema

_BOOLEAN = {"type": "boolean"}


def _schema(expression: str, **options) -> dict:
    return infer_value_schema(ast.parse(expression, mode="eval").body, **options)


@pytest.mark.parametrize(
    "expression",
    [
        "second_factor != User.SECOND_FACTOR_NONE",
        "a == b",
        "a < b",
        "a <= b",
        "a > b",
        "a >= b",
        "a is None",
        "a is not None",
        "a in rows",
        "a not in rows",
        "low <= value < high",
        "self.opt_str(x) == 'on'",
    ],
)
def test_a_comparison_is_a_boolean(expression):
    assert _schema(expression) == _BOOLEAN


@pytest.mark.parametrize("expression", ["not a", "not self.opt_str(x)", "not (a == b)"])
def test_a_negation_is_a_boolean(expression):
    assert _schema(expression) == _BOOLEAN


def test_a_comparison_or_none_is_a_nullable_boolean():
    assert _schema("a == b if c else None") == {"type": "boolean", "nullable": True}


def test_a_comparison_bound_to_a_local_is_a_boolean_where_the_local_is_read():
    tree = ast.parse("enabled = a != b\nresult = {'enabled': enabled}")
    binding, payload = tree.body
    locals_map = {"enabled": infer_value_schema(binding.value)}

    assert infer_value_schema(payload.value, locals_map)["properties"] == {
        "enabled": _BOOLEAN,
    }


@pytest.mark.parametrize("expression", ["a and b", "a or b", "-a", "~a", "+a"])
def test_what_returns_an_operand_is_not_called_a_boolean(expression):
    assert _schema(expression) == {}


def test_and_or_of_comparisons_is_a_boolean_through_its_operands():
    assert _schema("a == b and c < d") == _BOOLEAN
