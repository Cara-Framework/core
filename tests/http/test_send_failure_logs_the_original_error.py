"""A failure while sending a response is logged, not only answered with a 500.

``Response.__call__`` runs after the controller and outside the pipeline's
error logging. When it raised (a non-str header value, a header the server
refuses), ``BaseResponse._handle_error`` sent the 500, or closed a started
body, and no line anywhere named the exception. It now logs the original
error once, with its traceback, on ``cara.http.response``.
"""

from __future__ import annotations

import importlib
import logging
from unittest.mock import MagicMock

import pytest

from cara.http.response.BaseResponse import BaseResponse
from cara.http.response.Response import Response

_base_module = importlib.import_module("cara.http.response.BaseResponse")


@pytest.fixture(autouse=True)
def _production(monkeypatch):
    monkeypatch.setattr(_base_module, "config", lambda _key, default=None: False)


def _errors(caplog) -> list[logging.LogRecord]:
    return [
        r
        for r in caplog.records
        if r.name == "cara.http.response" and r.levelno == logging.ERROR
    ]


@pytest.mark.asyncio
async def test_a_header_that_cannot_render_is_logged_with_its_cause(caplog) -> None:
    response = Response(MagicMock()).json({"ok": True}).header("Retry-After", 30)
    sent: list[dict] = []

    async def send(event):
        sent.append(event)

    with caplog.at_level(logging.DEBUG):
        await response({"type": "http"}, None, send)

    assert sent[0]["type"] == "http.response.start"
    assert sent[0]["status"] == 500
    errors = _errors(caplog)
    assert len(errors) == 1
    assert errors[0].exc_info is not None
    assert errors[0].exc_info[0] is not None


@pytest.mark.asyncio
async def test_a_failure_after_the_headers_went_out_is_logged(caplog) -> None:
    response = BaseResponse(MagicMock())
    response._started = True
    sent: list[dict] = []

    async def send(event):
        sent.append(event)

    with caplog.at_level(logging.DEBUG):
        await response._handle_error(RuntimeError("body encoder failed"), send)

    assert sent == [{"type": "http.response.body", "body": b"", "more_body": False}]
    errors = _errors(caplog)
    assert len(errors) == 1
    assert errors[0].exc_info[1].args == ("body encoder failed",)
