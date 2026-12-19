"""The logging ``SlackChannel`` reports a refused delivery, not only a broken socket.

Live defect: ``requests.post`` does not raise on an HTTP answer, and the
channel never read the status. A revoked or archived webhook (403/404/410) or
Slack throttling (429) dropped every ERROR alert with no trace at all. A
transport error is reported by its class only: its text carries the webhook
URL, which is the secret.

The HTTP call is replaced at the module's ``requests`` name; nothing leaves
the machine.
"""

from __future__ import annotations

from importlib import import_module
from types import SimpleNamespace

import pytest
import requests

_MODULE = import_module("cara.logging.channels.SlackChannel")
_WEBHOOK = "https://hooks.slack.test/services/T000/B000/secret-part"


def _channel_answering(monkeypatch, answer):
    def post(*_args, **_kwargs):
        if isinstance(answer, BaseException):
            raise answer
        return SimpleNamespace(status_code=answer)

    monkeypatch.setattr(_MODULE, "requests", SimpleNamespace(post=post))
    return _MODULE.SlackChannel({}, _WEBHOOK)


@pytest.mark.parametrize("status", [403, 404, 410, 429, 500])
def test_an_http_refusal_is_reported(monkeypatch, capsys, status) -> None:
    _channel_answering(monkeypatch, status).write("ERROR boom\n")

    assert capsys.readouterr().err == (f"[SlackChannel] delivery failed: HTTP {status}\n")


def test_a_delivered_record_prints_nothing(monkeypatch, capsys) -> None:
    _channel_answering(monkeypatch, 200).write("ERROR boom\n")

    assert capsys.readouterr().err == ""


def test_a_transport_error_is_reported_without_the_webhook(monkeypatch, capsys) -> None:
    error = requests.ConnectionError(f"Max retries exceeded with url: {_WEBHOOK}")
    _channel_answering(monkeypatch, error).write("ERROR boom\n")

    err = capsys.readouterr().err
    assert err == "[SlackChannel] delivery failed: ConnectionError\n"
    assert "secret-part" not in err
