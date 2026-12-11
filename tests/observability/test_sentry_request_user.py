"""An error report names the account row, never the person.

The subprocessor page says the error tracker "is configured not to collect
personal data". A masked email (``j***@example.com``) still names a person on a
one-person domain, so the request scope carries the user id alone.
"""

from __future__ import annotations

import importlib
import sys
import types

import pytest

sentry = importlib.import_module("cara.observability.Sentry")


def _fake_sdk(monkeypatch) -> list[dict]:
    users: list[dict] = []
    sdk = types.ModuleType("sentry_sdk")
    sdk.set_user = users.append
    monkeypatch.setitem(sys.modules, "sentry_sdk", sdk)
    return users


def test_the_request_scope_carries_the_user_id_and_nothing_else(monkeypatch) -> None:
    users = _fake_sdk(monkeypatch)

    sentry.set_request_user(42)

    assert users == [{"id": "42"}]


def test_there_is_no_door_for_an_email(monkeypatch) -> None:
    """An email argument is refused, so no caller can hand one over."""
    _fake_sdk(monkeypatch)

    with pytest.raises(TypeError):
        sentry.set_request_user(42, "jane@janesmithgoods.com")  # type: ignore[call-arg]
