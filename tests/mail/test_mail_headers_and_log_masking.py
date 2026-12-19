"""Product mail headers on the wire, and the mail LogDriver's redaction.

``build_alternative_message`` is the builder every product mail rides
(``Mailer.send_email_outcome``): it must stamp the RFC 5322 mandatory
``Date``, a ``Message-ID`` when the caller has none, and a ``From`` that
stays one mailbox whatever specials the configured display name holds.
``LogDriver`` promises recipients never reach the log unmasked.
"""

from __future__ import annotations

import sys
from email import policy
from email.parser import BytesParser
from email.utils import getaddresses

from cara.mail import build_alternative_message, smtp_message_bytes
from cara.mail.drivers import LogDriver

log_driver_module = sys.modules["cara.mail.drivers.LogDriver"]


def _wire(**overrides):
    fields = {
        "subject": "Hello",
        "from_name": "Sender",
        "from_email": "alerts@example.com",
        "to_email": "owner@example.com",
        "text_body": "plain",
        "html_body": "<p>html</p>",
    }
    fields.update(overrides)
    message = build_alternative_message(**fields)
    return BytesParser(policy=policy.default).parsebytes(
        smtp_message_bytes(message)[: -len(b".\r\n")]
    )


def test_every_message_leaves_with_a_date_and_a_message_id():
    parsed = _wire()

    assert parsed["Date"] is not None and parsed["Date"].datetime is not None
    message_id = str(parsed["Message-ID"])
    assert message_id.startswith("<") and message_id.endswith("@example.com>")


def test_a_caller_message_id_and_date_replace_the_stamped_ones():
    parsed = _wire(
        headers={
            "Message-ID": "<thread-1@synkronus.io>",
            "Date": "Mon, 01 Jun 2026 10:00:00 +0000",
        }
    )

    assert parsed.get_all("Message-ID") == ["<thread-1@synkronus.io>"]
    assert parsed.get_all("Date") == ["Mon, 01 Jun 2026 10:00:00 +0000"]


def test_a_display_name_with_a_comma_stays_one_mailbox():
    parsed = _wire(from_name="Synkronus, Inc.")

    raw_from = parsed.get_all("From")
    assert len(raw_from) == 1
    assert getaddresses([str(raw_from[0])]) == [("Synkronus, Inc.", "alerts@example.com")]


def test_log_driver_masks_every_recipient_in_the_list(monkeypatch):
    lines: list[str] = []
    monkeypatch.setattr(
        log_driver_module.Log,
        "debug",
        lambda msg, *args, **_k: lines.append(msg % args if args else msg),
        raising=False,
    )

    LogDriver({}).send(
        {
            "to": ["john.doe@example.com", "jane@example.org"],
            "from": "Shop <sales.team@example.net>",
            "subject": "Hi",
            "text": "body",
        }
    )

    logged = "\n".join(lines)
    assert "john.doe@example.com" not in logged
    assert "jane@example.org" not in logged
    assert "sales.team@example.net" not in logged
    assert "j******@example.com" in logged and "j******@example.org" in logged
    assert "s******@example.net" in logged
