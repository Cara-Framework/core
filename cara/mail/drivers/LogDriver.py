"""
Log driver for Cara Framework mail system.

This driver logs emails instead of sending them,
useful for development and testing.
"""

from __future__ import annotations

from email.utils import getaddresses
from typing import Any

from cara.facades import Log
from cara.mail.contracts import MailContract
from cara.support import email_mask


def _masked_addresses(raw: Any) -> str:
    """Every address in ``raw`` (one string or a list) masked, comma-joined.

    ``Mailable.to_dict`` hands ``to`` over as a LIST, so each entry is
    parsed (``"Name <a@b>"`` included) and masked on its own; anything
    that is not an address reads ``***``.
    """
    if not raw:
        return ""
    entries = [raw] if isinstance(raw, str) else [str(item) for item in raw]
    return ", ".join(
        email_mask(address) or "***" for _name, address in getaddresses(entries)
    )


class LogDriver(MailContract):
    driver_name = "log"

    def __init__(self, config: dict[str, Any]):
        """
        Initialize log driver.

        Args:
            config: Driver configuration
        """
        self.config = config

    def send(self, mailable_data: dict[str, Any]) -> bool:
        """
        Log email instead of sending.

        Args:
            mailable_data: Email data to log

        Returns:
            True (always successful for logging)
        """
        # Use from address from mailable or driver config default
        from_address = mailable_data.get("from")
        if not from_address:
            from_address = self.config.get("from_address")

        # Log email details — redact recipient addresses and truncate
        # body content so PII and full message text never land in log
        # aggregation, even in dev/test environments.
        to_masked = _masked_addresses(mailable_data.get("to"))
        from_masked = _masked_addresses(from_address)
        content_preview = (mailable_data.get("text") or mailable_data.get("html") or "")[
            :80
        ]

        Log.debug("=== EMAIL LOG ===")
        Log.debug("To: %s", to_masked)
        Log.debug("From: %s", from_masked)
        Log.debug("Subject: %s", mailable_data.get("subject"))
        Log.debug("Content: %s...", content_preview)
        Log.debug("=================")

        return True
