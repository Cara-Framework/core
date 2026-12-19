"""A handler's own security header survives the global middleware; a slow
request that raises still warns; the WebSocket log names the client, not
the proxy.

Each test plays the losing scenario of the 2026-12-19 cold hunt
(``cara-security-2-03``, ``-06``, ``-07``).
"""

from __future__ import annotations

import asyncio
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import cara.middleware.http._SecurityHeaderPolicy as policy
from cara.exceptions.handlers._ExceptionResponseHeaders import (
    _EXCEPTION_RESPONSE_HEADERS,
)
from cara.exceptions.handlers.DefaultExceptionHandler import DefaultExceptionHandler
from cara.http import Response
from cara.middleware.http.RecordRequestMetrics import RecordRequestMetrics
from cara.middleware.http.SecurityHeaders import SecurityHeaders
from cara.middleware.ws.LogWSRequests import LogWSRequests
from cara.support import mask_ip

_metrics_module = sys.modules["cara.middleware.http.RecordRequestMetrics"]
_ws_log_module = sys.modules["cara.middleware.ws.LogWSRequests"]
_trusted_proxies = sys.modules["cara.security.TrustedProxies"]

_DEFAULT_CSP = (
    "default-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
)


@pytest.fixture
def default_policy(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        policy.configuration, "config", lambda _key, default=None: default
    )


def _through_security_headers(response: Response) -> Response:
    request = SimpleNamespace(scope={"scheme": "http", "headers": [], "client": None})

    async def handler(_request):
        return response

    return asyncio.run(SecurityHeaders(None).handle(request, handler))


# --- 03: the policy is a default, never an override -------------------------


def test_a_handler_csp_reaches_the_browser(default_policy) -> None:
    page = Response(MagicMock()).html(
        "<body style='margin:4rem'>Connected</body>",
        200,
        {"Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'"},
    )
    attachment = Response(MagicMock()).download(
        b"<svg/>",
        "x.svg",
        "image/svg+xml",
        headers={"Content-Security-Policy": "sandbox; default-src 'none'"},
    )

    assert _through_security_headers(page).header("Content-Security-Policy") == (
        "default-src 'none'; style-src 'unsafe-inline'"
    )
    assert _through_security_headers(attachment).header("Content-Security-Policy") == (
        "sandbox; default-src 'none'"
    )


def test_a_response_without_its_own_policy_gets_the_default(default_policy) -> None:
    response = _through_security_headers(Response(MagicMock()).json({"ok": True}))

    assert response.header("Content-Security-Policy") == _DEFAULT_CSP
    assert response.header("X-Frame-Options") == "DENY"


def test_an_exception_declared_header_is_not_sent_twice(default_policy) -> None:
    sent: list[dict] = []

    async def send(message):
        sent.append(message)

    exception = SimpleNamespace(response_headers={"Content-Security-Policy": "sandbox"})
    # No application: the manual fallback, which sends every line it is given.
    asyncio.run(
        DefaultExceptionHandler().send_response(
            {"error": "x"},
            400,
            {"type": "http", "headers": [], "client": None, "scheme": "http"},
            None,
            send,
            headers=_EXCEPTION_RESPONSE_HEADERS.declared(exception),
        )
    )
    csp = [
        value
        for name, value in sent[0]["headers"]
        if name.lower() == b"content-security-policy"
    ]
    assert csp == [b"sandbox"]


# --- 06: a slow request that raises still warns ------------------------------


def test_a_slow_request_that_raises_still_warns(monkeypatch) -> None:
    clock = iter([100.0, 125.0])
    monkeypatch.setattr(
        _metrics_module, "time", SimpleNamespace(time=lambda: next(clock))
    )
    monkeypatch.setattr(
        _metrics_module,
        "PathRedaction",
        SimpleNamespace(loggable_path=lambda path, _app: path),
    )
    log = MagicMock()
    monkeypatch.setattr(_metrics_module, "Log", log)
    request = SimpleNamespace(path="/api/orders", method="GET")

    async def statement_timeout(_request):
        raise TimeoutError("canceling statement due to statement timeout")

    with pytest.raises(TimeoutError):
        asyncio.run(RecordRequestMetrics(MagicMock()).handle(request, statement_timeout))

    log.warning.assert_called_once()
    assert "Slow request: GET /api/orders took 25000ms" in log.warning.call_args[0][0]


# --- 07: the WebSocket log names the client behind the trusted proxy ---------


def test_the_ws_log_names_the_client_not_the_proxy(monkeypatch) -> None:
    monkeypatch.setattr(
        _trusted_proxies, "is_trusted_proxy", lambda address: address == "10.0.0.2"
    )
    log = MagicMock()
    monkeypatch.setattr(_ws_log_module, "Log", log)
    socket = SimpleNamespace(
        path="/ws/deals",
        scope={
            "client": ("10.0.0.2", 5555),
            "headers": [(b"x-forwarded-for", b"203.0.113.9")],
        },
    )

    async def route(_socket):
        return None

    asyncio.run(LogWSRequests(MagicMock()).handle(socket, route))

    connect = log.debug.call_args_list[0][0]
    assert connect[1] == mask_ip("203.0.113.9")
    assert connect[2] == "-"  # the proxy's port is not the client's
    assert mask_ip("10.0.0.2") not in connect


def test_the_ws_log_keeps_a_direct_peer_and_its_port(monkeypatch) -> None:
    monkeypatch.setattr(_trusted_proxies, "is_trusted_proxy", lambda _address: False)
    log = MagicMock()
    monkeypatch.setattr(_ws_log_module, "Log", log)
    socket = SimpleNamespace(
        path="/ws/deals",
        scope={
            "client": ("198.51.100.7", 4444),
            "headers": [(b"x-forwarded-for", b"203.0.113.9")],
        },
    )

    async def route(_socket):
        return None

    asyncio.run(LogWSRequests(MagicMock()).handle(socket, route))

    connect = log.debug.call_args_list[0][0]
    assert connect[1:3] == (mask_ip("198.51.100.7"), 4444)
