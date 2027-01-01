"""Threshold resolution shared by ``gt`` / ``gte`` / ``lt`` / ``lte``.

A comparison rule's argument is either a number (``gt:0``) or the name of
another payload field (``lte:max_price``); nothing else. The rules used to
look every argument up as a payload key first and fall back to the literal
only when the key was absent, so ``{"amount": "0.00", "0": "-1"}`` moved the
``gt:0`` bound to -1, and an argument that was neither (``gt:``, ``gt:0,5``)
took the absent-field branch and passed every value.

Here a number is always a literal and never looked up; a field name is a
reference (absent or null referenced field = no-op, pinned by
``test_cross_field_comparison_absent_field.py``); any other argument is a
broken rule and fails the value, like a missing argument does.
"""

from __future__ import annotations

import math
import operator
import re
from collections.abc import Callable
from typing import Any

from cara.validation.rules.BaseRule import BaseRule

# A field reference starts like an identifier. Dotted and wildcard paths match
# here so they reach ``BaseRule.referenced``, which refuses them as a broken
# rule (a reference is a top-level field name) instead of failing the value.
_FIELD_REFERENCE = re.compile(r"[A-Za-z_][A-Za-z0-9_.*-]*")

_OPERATORS: dict[str, Callable[[Any, Any], bool]] = {
    "gt": operator.gt,
    "gte": operator.ge,
    "lt": operator.lt,
    "lte": operator.le,
}


def _compare_to_threshold(rule: str, value: Any, params: dict[str, Any]) -> bool:
    """Judge ``value`` against the ``rule`` argument held in ``params``."""
    threshold = params.get(rule)
    if threshold is None or value is None:
        return False
    bound = BaseRule.as_number(threshold)
    if isinstance(bound, float) and not math.isfinite(bound):
        # ``inf`` / ``nan`` are words, not bounds; ``1e999`` overflows.
        bound = None
    if bound is None:
        if not isinstance(threshold, str) or not _FIELD_REFERENCE.fullmatch(threshold):
            return False
        other = BaseRule.referenced(params, rule, threshold)
        if other is None:
            return True
        bound = BaseRule.as_number(other)
    number = BaseRule.as_number(value)
    if bound is None or number is None:
        return False
    return _OPERATORS[rule](number, bound)
