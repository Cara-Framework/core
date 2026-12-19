"""The HTTP conductor hands a failure on untouched, and logs none of it.

The exception handler (``ExceptionProvider``'s wrapper around
``_handle_request``) is the one place a failure is logged, captured and
answered. The conductor used to log every 5xx itself before re-raising, so
each one reached the log, and the ERROR+ Slack sink, twice. Its own status
check also compared ``status_code >= 500`` with no ``None`` guard: an
exception whose ``status_code`` is ``None`` (the handler reads that as "no
status") became a ``TypeError`` that replaced the real failure on its way to
the handler, its log and Sentry.
"""

from __future__ import annotations

import importlib
from typing import Any

import pytest

from cara.middleware import MiddlewareCapsule
from cara.routing import Route, Router

_conductor_mod = importlib.import_module("cara.conductors.http.HttpConductor")
HttpConductor = _conductor_mod.HttpConductor


class _Request:
    def load(self, scope: dict, _receive: Any) -> _Request:
        self.path, self.method = scope["path"], scope["method"]
        return self

    def set_route(self, _route) -> _Request:
        return self

    def load_params(self, _params: dict[str, Any]) -> _Request:
        return self


class _Response:
    def is_sent(self) -> bool:
        return False

    async def __call__(self, _scope, _receive, _send) -> None:
        raise AssertionError("a failed request sends nothing from the conductor")


class _ResetAuth:
    def __init__(self, application) -> None:
        self.application = application

    async def terminate(self, _request, _response) -> None:
        return None


class _Application:
    def __init__(self, route: Route) -> None:
        self.capsule = MiddlewareCapsule(application=None)
        self.router = Router(None, route)

    def make(self, name: str):
        assert name == "middleware_http"
        return self.capsule


class _Log:
    def __init__(self) -> None:
        self.records: list[tuple[str, tuple]] = []

    def error(self, *args, **_kwargs) -> None:
        self.records.append(("error", args))

    def warning(self, *args, **_kwargs) -> None:
        self.records.append(("warning", args))


class _NoStatus(RuntimeError):
    """A failure that carries ``status_code = None``: no status of its own."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.status_code = None


@pytest.fixture
def log(monkeypatch) -> _Log:
    recorder = _Log()
    monkeypatch.setattr(_conductor_mod, "ResetHttpAuth", _ResetAuth)
    monkeypatch.setattr(_conductor_mod, "Log", recorder)
    return recorder


async def _serve_failing(failure: Exception) -> None:
    route = Route.get("/pay", lambda *_a: None)

    async def controller(_arguments):
        raise failure

    route.controller = type("_C", (), {"handle": staticmethod(controller)})()
    conductor = HttpConductor(_Application(route))
    conductor.router = conductor.application.router
    scope = {"type": "http", "path": "/pay", "method": "GET"}
    await conductor._handle_request(scope, None, None, _Request(), _Response())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        _NoStatus("Paddle Billing could not be reached"),
        RuntimeError("unexpected"),
    ],
)
async def test_the_failure_reaches_the_handler_as_raised_and_unlogged(log, failure):
    with pytest.raises(type(failure)) as raised:
        await _serve_failing(failure)

    assert raised.value is failure
    assert log.records == []
