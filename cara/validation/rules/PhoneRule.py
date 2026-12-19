from __future__ import annotations

import re
from typing import Any

from cara.validation.MessageFormatter import MessageFormatter

from .BaseRule import BaseRule


class PhoneRule(BaseRule):
    def validate(self, field: str, value: Any, params: dict[str, Any]) -> bool:
        if value is None or not isinstance(value, str):
            return False
        # Judge the value as sent: ``validated()`` hands back this exact
        # string, so a stripped check approved ``" +15551234567"`` and the
        # space reached storage. Trimming belongs in prepare_for_validation.
        return re.fullmatch(r"\+[0-9]{7,15}", value) is not None

    def default_message(self, field: str, params: dict[str, Any]) -> str:
        attribute = MessageFormatter.format_attribute_name(field)
        return (
            f"The {attribute.lower()} field must be a valid phone number in E.164 format."
        )
