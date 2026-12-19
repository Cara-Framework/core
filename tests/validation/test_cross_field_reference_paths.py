"""A cross-field reference is a top-level field name; a path is a broken rule.

``required_if`` / ``required_unless`` / ``required_with`` /
``required_without``, ``same`` / ``different``, ``gt`` / ``gte`` / ``lt`` /
``lte`` and the ``after`` / ``before`` date pairs read another payload field.
They look it up at the top level of the payload only. A reference written as a
path (``items.*.type``, ``shipping.country``) used to be looked up as a
top-level key, found absent, and read as "the other field was not sent": the
rule passed every value, so ``items.*.price: required_if:items.*.type,paid``
accepted a paid item with no price and ``items.*.max: gte:items.*.min``
accepted max < min.

A rule that cannot honour its declaration must say so: every such reference
raises ``ConfigurationException`` naming the rule and the reference. Literal
arguments that happen to contain a dot (``gt:0.5``, a date with fractional
seconds) stay literals.
"""

from __future__ import annotations

import pytest

from cara.exceptions import ConfigurationException
from cara.validation import Validation


def _make(data: dict, rules: dict):
    return Validation.make(data, rules)


@pytest.mark.parametrize(
    ("data", "rules", "rule", "reference"),
    [
        (
            {"items": [{"type": "paid"}]},
            {"items": "array", "items.*.price": "required_if:items.*.type,paid"},
            "required_if",
            "items.*.type",
        ),
        (
            {"items": [{"type": "free"}]},
            {"items": "array", "items.*.price": "required_unless:items.*.type,free"},
            "required_unless",
            "items.*.type",
        ),
        (
            {"items": [{"min": 5}]},
            {"items": "array", "items.*.max": "required_with:items.*.min"},
            "required_with",
            "items.*.min",
        ),
        (
            {"items": [{"min": 5}]},
            {"items": "array", "items.*.max": "required_without:items.*.min"},
            "required_without",
            "items.*.min",
        ),
        (
            {"items": [{"max": 3, "min": 5}]},
            {"items": "array", "items.*.max": "gte:items.*.min"},
            "gte",
            "items.*.min",
        ),
        (
            {"items": [{"max": 3, "min": 5}]},
            {"items": "array", "items.*.max": "gt:items.*.min"},
            "gt",
            "items.*.min",
        ),
        (
            {"items": [{"min": 5, "max": 3}]},
            {"items": "array", "items.*.min": "lte:items.*.max"},
            "lte",
            "items.*.max",
        ),
        (
            {"items": [{"min": 5, "max": 3}]},
            {"items": "array", "items.*.min": "lt:items.*.max"},
            "lt",
            "items.*.max",
        ),
        (
            {"a": "x", "nested": {"b": "y"}},
            {"a": "same:nested.b"},
            "same",
            "nested.b",
        ),
        (
            {"a": "x", "nested": {"b": "x"}},
            {"a": "different:nested.b"},
            "different",
            "nested.b",
        ),
        (
            {"end": "2026-01-01", "range": {"start": "2026-02-01"}},
            {"end": "after:range.start"},
            "after",
            "range.start",
        ),
        (
            {"end": "2026-01-01", "range": {"start": "2026-02-01"}},
            {"end": "after_or_equal:range.start"},
            "after_or_equal",
            "range.start",
        ),
        (
            {"start": "2026-03-01", "range": {"end": "2026-02-01"}},
            {"start": "before:range.end"},
            "before",
            "range.end",
        ),
        (
            {"start": "2026-03-01", "range": {"end": "2026-02-01"}},
            {"start": "before_or_equal:range.end"},
            "before_or_equal",
            "range.end",
        ),
    ],
)
def test_path_reference_raises_instead_of_passing(data, rules, rule, reference):
    with pytest.raises(ConfigurationException) as raised:
        _make(data, rules)
    assert rule in str(raised.value)
    assert reference in str(raised.value)


def test_required_with_raises_on_any_path_among_several_references():
    with pytest.raises(ConfigurationException, match="other.code"):
        _make({"name": "x"}, {"code": "required_with:name,other.code"})


@pytest.mark.parametrize(
    ("data", "rules", "passes"),
    [
        ({"type": "paid"}, {"price": "required_if:type,paid"}, False),
        ({"type": "free"}, {"price": "required_if:type,paid"}, True),
        ({"type": "free"}, {"price": "required_unless:type,free"}, True),
        ({"min": 1}, {"max": "required_with:min"}, False),
        ({}, {"max": "required_without:min"}, False),
        ({"min": 5, "max": 3}, {"max": "gte:min"}, False),
        ({"min": 5, "max": 7}, {"max": "gte:min"}, True),
        ({"a": "x", "b": "x"}, {"a": "same:b"}, True),
        ({"a": "x", "b": "x"}, {"a": "different:b"}, False),
        ({"s": "2026-01-01", "e": "2025-12-01"}, {"e": "after:s"}, False),
        ({"s": "2026-01-01", "e": "2026-02-01"}, {"e": "after_or_equal:s"}, True),
        ({"s": "2026-03-01", "e": "2026-02-01"}, {"s": "before:e"}, False),
        ({"s": "2026-01-01", "e": "2026-02-01"}, {"s": "before_or_equal:e"}, True),
    ],
)
def test_top_level_references_keep_working(data, rules, passes):
    assert _make(data, rules).passes() is passes


@pytest.mark.parametrize(
    ("data", "rules", "passes"),
    [
        ({"amount": "0.4"}, {"amount": "gt:0.5"}, False),
        ({"amount": "0.6"}, {"amount": "gt:0.5"}, True),
        (
            {"at": "2026-01-01T10:00:00.400000"},
            {"at": "after:2026-01-01T10:00:00.500000"},
            False,
        ),
        (
            {"at": "2026-01-01T10:00:00.600000"},
            {"at": "after:2026-01-01T10:00:00.500000"},
            True,
        ),
        (
            {"at": "2026-01-01T10:00:00.400000"},
            {"at": "before_or_equal:2026-01-01T10:00:00.500000"},
            True,
        ),
    ],
)
def test_literals_with_a_dot_stay_literals(data, rules, passes):
    assert _make(data, rules).passes() is passes
