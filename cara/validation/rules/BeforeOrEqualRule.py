"""Before-or-equal date rule. Usage: ``before_or_equal:2025-12-31`` or ``before_or_equal:other_field``."""

from __future__ import annotations

from typing import Any

from cara.validation.MessageFormatter import MessageFormatter
from cara.validation.rules.BaseRule import BaseRule
from cara.validation.rules.DateRule import _parse_date


class BeforeOrEqualRule(BaseRule):
    """Validates that a date is before or equal to a given date/field."""

    def validate(self, field: str, value: Any, params: dict[str, Any]) -> bool:
        target = params.get("before_or_equal")
        if not target or value is None:
            return False
        # A date literal is never looked up; anything else names a
        # top-level field (see ``BaseRule.referenced``).
        compare = _parse_date(target)
        if compare is None:
            compare = _parse_date(self.referenced(params, "before_or_equal", target))
        v = _parse_date(value)
        if compare is None or v is None:
            return False
        try:
            return v <= compare
        except TypeError:
            return False

    def default_message(self, field: str, params: dict[str, Any]) -> str:
        attr = MessageFormatter.format_attribute_name(field)
        return f"The {attr.lower()} must be a date before or equal to {params.get('before_or_equal', '')}."
