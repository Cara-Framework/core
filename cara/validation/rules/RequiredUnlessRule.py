"""
RequiredUnless Validation Rule.

Field is required unless another field equals any of the given values.
Usage: ``required_unless:other_field,value[,value…]``.
"""

from __future__ import annotations

from typing import Any

from cara.validation.MessageFormatter import MessageFormatter
from cara.validation.rules.BaseRule import BaseRule
from cara.validation.rules.RequiredIfRule import _quoted_values, _values_match


class RequiredUnlessRule(BaseRule):
    def validate(self, field: str, value: Any, params: dict[str, Any]) -> bool:
        raw = params.get("required_unless")
        if not raw:
            return True
        parts = [p.strip() for p in raw.split(",")]
        if len(parts) < 2:
            return True
        # Any listed value lifts the requirement (Laravel's grammar).
        other_field, expected = parts[0], parts[1:]
        actual = self.referenced(params, "required_unless", other_field)
        # See ``_values_match`` in RequiredIfRule for the full
        # rationale — the bare ``str(actual) == expected`` form this
        # replaces silently broke on bools (``str(False) == "false"``
        # is False because Python capitalises the string form) and
        # was case-sensitive against literal rule strings that came
        # from form-uppercased HTTP input. Sharing the helper keeps
        # the sibling cross-field rules in lockstep — if a future
        # contributor relaxes the comparison on one, the other moves
        # with it.
        if any(_values_match(actual, candidate) for candidate in expected):
            return True
        if value is None:
            return False
        return not (isinstance(value, str) and value.strip() == "")

    def default_message(self, field: str, params: dict[str, Any]) -> str:
        attr = MessageFormatter.format_attribute_name(field)
        raw = params.get("required_unless", "")
        parts = [p.strip() for p in raw.split(",")]
        other = parts[0] if parts else ""
        expected = _quoted_values(parts[1:])
        if other and expected:
            return f"The {attr.lower()} field is required unless {other} is {expected}."
        return f"The {attr.lower()} field is required unless the given condition is met."
