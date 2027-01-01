"""Less-than-or-equal rule. Usage: ``lte:10`` or ``lte:field``."""

from __future__ import annotations

from typing import Any

from cara.validation.MessageFormatter import MessageFormatter
from cara.validation.rules._ThresholdComparison import _compare_to_threshold
from cara.validation.rules.BaseRule import BaseRule


class LteRule(BaseRule):
    def validate(self, field: str, value: Any, params: dict[str, Any]) -> bool:
        # Literal number or field reference; see ``_ThresholdComparison``.
        # When the threshold names a field that is absent from the
        # payload, the cross-field check is a no-op (passes): a
        # single-bound range query (``?min_price=50`` with no
        # ``max_price``) under ``min_price: lte:max_price`` has nothing
        # to compare and nothing to violate (Laravel's ``lte:<field>``).
        return _compare_to_threshold("lte", value, params)

    def default_message(self, field: str, params: dict[str, Any]) -> str:
        attr = MessageFormatter.format_attribute_name(field)
        return (
            f"The {attr.lower()} must be less than or equal to {params.get('lte', '')}."
        )
