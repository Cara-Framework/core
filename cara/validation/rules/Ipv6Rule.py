"""IPv6-only rule. Usage: ``ipv6``."""

from __future__ import annotations

import ipaddress
from typing import Any

from cara.validation.MessageFormatter import MessageFormatter
from cara.validation.rules.BaseRule import BaseRule


class Ipv6Rule(BaseRule):
    def validate(self, field: str, value: Any, params: dict[str, Any]) -> bool:
        # Strings only, and no scope id (``fe80::1%eth0``); see ``IpRule``.
        if not isinstance(value, str) or "%" in value:
            return False
        try:
            ipaddress.IPv6Address(value)
            return True
        except ValueError:
            return False

    def default_message(self, field: str, params: dict[str, Any]) -> str:
        attr = MessageFormatter.format_attribute_name(field)
        return f"The {attr.lower()} must be a valid IPv6 address."
