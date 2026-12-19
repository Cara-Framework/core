"""IP address rule (v4 or v6). Usage: ``ip``."""

from __future__ import annotations

import ipaddress
from typing import Any

from cara.validation.MessageFormatter import MessageFormatter
from cara.validation.rules.BaseRule import BaseRule


class IpRule(BaseRule):
    def validate(self, field: str, value: Any, params: dict[str, Any]) -> bool:
        # Strings only, and no IPv6 scope id (``fe80::1%eth0``): Python
        # accepts any text after ``%`` — a newline included — while
        # Laravel's ``filter_var(FILTER_VALIDATE_IP)`` refuses the form.
        if not isinstance(value, str) or "%" in value:
            return False
        try:
            ipaddress.ip_address(value)
            return True
        except ValueError:
            return False

    def default_message(self, field: str, params: dict[str, Any]) -> str:
        attr = MessageFormatter.format_attribute_name(field)
        return f"The {attr.lower()} must be a valid IP address."
