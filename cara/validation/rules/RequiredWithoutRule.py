"""
RequiredWithout Validation Rule.

Field becomes required when any of the listed fields is NOT present.
Usage: ``required_without:field1,field2,...``.
"""

from __future__ import annotations

from typing import Any

from cara.validation.MessageFormatter import MessageFormatter
from cara.validation.rules.BaseRule import BaseRule


def _is_present(v) -> bool:
    if v is None:
        return False
    return not (isinstance(v, str) and v.strip() == "")


class RequiredWithoutRule(BaseRule):
    def validate(self, field: str, value: Any, params: dict[str, Any]) -> bool:
        raw = params.get("required_without")
        if not raw:
            return True
        others = [p.strip() for p in raw.split(",")]
        sent = [
            _is_present(self.referenced(params, "required_without", o)) for o in others
        ]
        if all(sent):
            return True
        return _is_present(value)

    def default_message(self, field: str, params: dict[str, Any]) -> str:
        attr = MessageFormatter.format_attribute_name(field)
        raw = params.get("required_without", "")
        return f"The {attr.lower()} field is required when {raw} is not present."
