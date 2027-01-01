"""Greater-than comparison rule.

Usage: ``gt:10`` or ``gt:other_field``.
"""

from __future__ import annotations

from typing import Any

from cara.validation.MessageFormatter import MessageFormatter
from cara.validation.rules._ThresholdComparison import _compare_to_threshold
from cara.validation.rules.BaseRule import BaseRule


class GtRule(BaseRule):
    def validate(self, field: str, value: Any, params: dict[str, Any]) -> bool:
        # Literal number or field reference; see ``_ThresholdComparison``
        # (an absent referenced field is a no-op, a literal is never looked up).
        return _compare_to_threshold("gt", value, params)

    def default_message(self, field: str, params: dict[str, Any]) -> str:
        attr = MessageFormatter.format_attribute_name(field)
        return f"The {attr.lower()} must be greater than {params.get('gt', '')}."
