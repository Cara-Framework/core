"""
Slack Logging Channel for the Cara framework.

This module provides a logging channel that sends log records to a Slack webhook.
"""

from __future__ import annotations

import json
import sys
from typing import Any

import requests


class SlackChannel:
    """Sends ERROR+ messages to a Slack channel via webhook."""

    def __init__(self, slack_cfg: dict[str, Any], webhook_url: str) -> None:
        self._slack_cfg = slack_cfg
        self._webhook_url = webhook_url

    def write(self, message: Any) -> None:
        """
        Called by Loguru.

        Posts `message` to Slack via webhook.
        """
        payload = {
            "channel": self._slack_cfg.get("CHANNEL", "#errors"),
            "username": self._slack_cfg.get("USERNAME", "app-logger"),
            "icon_emoji": self._slack_cfg.get("ICON_EMOJI", ":warning:"),
            "text": message.strip(),
        }
        # Log delivery to Slack is best-effort, but a failure is reported:
        # repeated ones mean a revoked webhook or throttling. ``requests``
        # does not raise on an HTTP answer, so a 403/404/410/429 was a
        # delivery failure that printed nothing. Only the exception's class
        # is printed: a transport error's text carries the webhook URL,
        # which is the secret.
        try:
            response = requests.post(
                self._webhook_url,
                data=json.dumps(payload),
                headers={"Content-Type": "application/json"},
                timeout=2,
            )
        except Exception as exc:
            print(
                f"[SlackChannel] delivery failed: {type(exc).__name__}",
                file=sys.stderr,
            )
            return
        if not 200 <= response.status_code < 300:
            print(
                f"[SlackChannel] delivery failed: HTTP {response.status_code}",
                file=sys.stderr,
            )

    def flush(self) -> None:
        """No-op."""
        pass
