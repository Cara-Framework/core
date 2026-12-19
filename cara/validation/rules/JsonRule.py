"""JSON-string rule. Usage: ``json``."""

from __future__ import annotations

import json
from typing import Any

from cara.validation.MessageFormatter import MessageFormatter
from cara.validation.rules.BaseRule import BaseRule


class JsonRule(BaseRule):
    def validate(self, field: str, value: Any, params: dict[str, Any]) -> bool:
        if not isinstance(value, str):
            return False
        # RecursionError: deep nesting (``[`` * 200_000) is malformed client
        # input, as ``MakesBodyParsing.json`` already classifies it.
        try:
            json.loads(value)
            return True
        except ValueError, TypeError, RecursionError:
            return False

    def default_message(self, field: str, params: dict[str, Any]) -> str:
        attr = MessageFormatter.format_attribute_name(field)
        return f"The {attr.lower()} must be a valid JSON string."
