"""Same rule. Usage: ``same:other_field``."""

from __future__ import annotations

from typing import Any

from cara.validation.MessageFormatter import MessageFormatter
from cara.validation.rules.BaseRule import BaseRule


class SameRule(BaseRule):
    def validate(self, field: str, value: Any, params: dict[str, Any]) -> bool:
        other = params.get("same")
        if not other:
            return False
        return value == self.referenced(params, "same", other)

    def default_message(self, field: str, params: dict[str, Any]) -> str:
        attr = MessageFormatter.format_attribute_name(field)
        return f"The {attr.lower()} and {params.get('same', '')} must match."
