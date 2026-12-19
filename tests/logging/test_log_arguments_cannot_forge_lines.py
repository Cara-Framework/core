"""A value handed to the logger cannot forge a log line or drive the terminal.

An unauthenticated ``GET /api/x%0A<fake entry>%1B[2K`` reaches the app with a
real newline and ESC in ``scope["path"]`` (ASGI decodes it). No route
matches, so the router raises ``No route matches path '<decoded path>'`` and
``LogHttpRequests`` wrote that exception text raw on its ``HTTP FAIL`` line
(and ``DefaultExceptionHandler.log_exception`` again on the next line, the
same ``"%s: %s"`` shape): a forged second entry and a live ANSI sequence.

The logger now escapes the control characters of every ``%s`` ARGUMENT (and
of the ``context`` values); the template, which carries the code's own colour
codes and line breaks, is untouched.
"""

from __future__ import annotations

import asyncio
import importlib
from types import SimpleNamespace

import pytest
from loguru import logger as _loguru_logger

from cara.exceptions import RouteNotFoundException
from cara.logging import CategoryFilter, Logger
from cara.middleware.http import LogHttpRequests
from cara.routing import Router
from cara.support import escape_log_controls, format_log_message
from cara.testing.fakes.LogFake import LogFake

log_module = importlib.import_module("cara.middleware.http.LogHttpRequests")
redaction_module = importlib.import_module("cara.middleware.http.PathRedaction")
scheduler_module = importlib.import_module("cara.scheduling.drivers.APSchedulerDriver")

_FORGED = "\n2026-12-19 03:00:00 | INFO | auth | root signed in from 10.0.0.1\x1b[2K"


def _logger() -> Logger:
    return Logger(
        config={
            "default": "testing",
            "stacks": {"testing": ["console"]},
            "channels": {"console": {"ENABLED": True, "LEVEL": "DEBUG"}},
            "slack": {},
        }
    )


@pytest.fixture
def written(monkeypatch):
    """Every message the real logger hands its sinks."""
    monkeypatch.setattr(CategoryFilter, "should_log", staticmethod(lambda *_: True))
    _logger()  # the first Logger resets loguru's sinks: set up before adding ours
    lines: list[str] = []
    sink = _loguru_logger.add(lambda m: lines.append(m.record["message"]), level="DEBUG")
    yield lines
    _loguru_logger.remove(sink)


def _assert_one_inert_line(line: str) -> None:
    assert "\n" not in line and "\r" not in line
    assert "\x1b" not in line
    assert "%0A" in line and "%1B[2K" in line


def test_http_fail_line_of_an_unmatched_control_char_path_is_one_line(
    monkeypatch, written
):
    logger = _logger()
    monkeypatch.setattr(log_module, "Log", logger)
    monkeypatch.setattr(redaction_module, "config", lambda _key, default=None: default)
    router = Router(None)
    path = f"/api/x{_FORGED}"

    async def route(request):
        # The real router's own refusal, quoting the decoded path.
        router.find(request.path, request.method)

    middleware = LogHttpRequests(SimpleNamespace(make=lambda _key: router))
    request = SimpleNamespace(
        path=path,
        method="GET",
        ip=lambda: "203.0.113.9",
        scope={"query_string": b"", "headers": []},
    )

    with pytest.raises(RouteNotFoundException):
        asyncio.run(middleware.handle(request, route))

    (line,) = [m for m in written if "HTTP FAIL" in m]
    assert "RouteNotFoundException: No route matches path" in line
    _assert_one_inert_line(line)


def test_exception_handler_shape_is_escaped(written):
    # ``DefaultExceptionHandler.log_exception`` logs ``"%s: %s"`` with the
    # exception under ``cara.exceptions``.
    exc = RouteNotFoundException(f"No route matches path '/api/x{_FORGED}'")
    _logger().warning(
        "%s: %s",
        type(exc).__name__,
        exc,
        category="cara.exceptions",
        context={"status_code": 404, "path": f"/api/x{_FORGED}"},
    )

    (line,) = written
    _assert_one_inert_line(line)
    assert "[status_code=404]" in line


def test_template_keeps_its_own_colour_codes_and_breaks(written):
    _logger().info("\x1b[2m🌐 HTTP:\x1b[0m %s\nsecond", "ok")

    (line,) = written
    assert line == "\x1b[2m🌐 HTTP:\x1b[0m ok\nsecond"


@pytest.mark.parametrize(
    ("template", "args", "expected"),
    [
        ("%s", ("a\nb\x1b\x7f\x85",), "a%0Ab%1B%7F%85"),
        ("%d items at %.2f", (3, 1.5), "3 items at 1.50"),
        ("%r", ("a\nb",), "'a\\nb'"),  # repr already escapes: unchanged
        ("%s", ({"ua": "x\ny"},), "{'ua': 'x\\ny'}"),
        ("%.3s|", ("ab\ncd",), "ab%|"),
        ("no placeholder", ("x\ny",), "no placeholder x%0Ay"),
        ("100% done", (), "100% done"),
        ("%s", (None,), "None"),
        ("%s", ("çay é 🙂 \xa0",), "çay é 🙂 \xa0"),
    ],
)
def test_format_log_message(template, args, expected):
    assert format_log_message(template, args) == expected
    assert Logger._interpolate(template, args) == expected


def test_escape_log_controls_is_the_access_log_sanitizer():
    assert log_module._sanitize_log_path is escape_log_controls
    assert escape_log_controls("") == ""


def test_log_fake_records_what_the_logger_writes():
    fake = LogFake()
    fake.warning("%s: %s", "RouteNotFoundException", f"/x{_FORGED}")

    (record,) = fake.records
    _assert_one_inert_line(record.message)


def test_scheduler_traceback_stays_multi_line(monkeypatch, written):
    # The one caller that handed a multi-line traceback as a ``%s`` argument
    # now hands the exception as ``exc_info``, written as a traceback is.
    monkeypatch.setattr(scheduler_module, "Log", _logger())
    try:
        raise RuntimeError("job broke")
    except RuntimeError as exc:
        error = exc
    event = SimpleNamespace(exception=error, job_id="sync", traceback="tb text")

    scheduler_module._job_error_listener(event)

    (line,) = [m for m in written if "traceback:" in m]
    assert line.startswith("Scheduled job 'sync' traceback:\nTraceback (most recent")
    assert line.rstrip().endswith("RuntimeError: job broke")
