"""Two holes the wave-1 log escaping left (review minors of cara-security-1-01).

1. ``Log.with_context(corr=...)`` glued ``[k=v]`` onto the TEMPLATE, which is
   never escaped and is ``%``-interpolated: a job whose ``corr`` came from a
   client's ``X-Request-ID`` wrote its control characters raw, and a ``%`` in
   it broke the interpolation of the call's own arguments. The bound context
   now travels as ``context=``, the one escaped path; the correlation id the
   logger binds to every line is escaped too.
2. ``exc_info=<BaseException>`` (what APScheduler hands over for a job killed
   by ``CancelledError`` / ``SystemExit``) was dropped: the scheduler wrote
   "traceback:" with nothing after it.
"""

from __future__ import annotations

import asyncio
import contextvars
import importlib
from types import SimpleNamespace

import pytest
from loguru import logger as _loguru_logger

from cara.context import ExecutionContext
from cara.logging import CategoryFilter, Logger
from cara.testing.fakes.LogFake import LogFake

scheduler_module = importlib.import_module("cara.scheduling.drivers.APSchedulerDriver")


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
def records(monkeypatch):
    """Every record the real logger hands its sinks (message + bound extra)."""
    monkeypatch.setattr(CategoryFilter, "should_log", staticmethod(lambda *_: True))
    _logger()  # the first Logger resets loguru's sinks: set up before adding ours
    seen: list[dict] = []
    sink = _loguru_logger.add(lambda m: seen.append(m.record), level="DEBUG")
    yield seen
    _loguru_logger.remove(sink)


def test_a_bound_context_value_cannot_forge_a_line_or_break_the_arguments(records):
    # A job's ``corr`` from a client header: a C1 NEL (passes h11), a
    # newline, an ESC, and a stray ``%s`` the template would have consumed.
    scoped = _logger().with_context(job_id="J1", corr="abc\x85x\n%s\x1b[2K")

    scoped.info("collected %s rows", 12)

    (record,) = records
    line = record["message"]
    assert line.startswith("collected 12 rows [job_id=J1] [corr=abc%85x%0A%s%1B[2K]")
    assert "\n" not in line and "\x1b" not in line and "\x85" not in line


def test_a_call_context_adds_to_the_bound_one(records):
    _logger().with_context(job_id="J1").warning("slow", context={"order": 7})

    (record,) = records
    assert record["message"].startswith("slow [job_id=J1] [order=7]")


def test_the_bound_correlation_id_is_escaped(records):
    def emit() -> None:
        ExecutionContext.set_correlation_id("req\x85\x9b2K")
        _logger().info("hello")

    contextvars.copy_context().run(emit)

    (record,) = records
    assert record["extra"]["request_id"] == "req%85%9B2K"


def test_the_fake_scoped_logger_records_what_the_real_one_writes():
    log = LogFake()

    log.with_context(corr="a\nb%s").info("done %s", "x")

    assert [r.message for r in log.records] == ["done x [corr=a%0Ab%s]"]


def test_a_job_killed_by_cancellation_still_writes_its_traceback(monkeypatch, records):
    monkeypatch.setattr(scheduler_module, "Log", _logger())
    try:
        raise asyncio.CancelledError("drained")
    except asyncio.CancelledError as exc:
        error = exc
    event = SimpleNamespace(exception=error, job_id="sync", traceback="tb text")

    scheduler_module._job_error_listener(event)

    (line,) = [r["message"] for r in records if "traceback:" in r["message"]]
    assert line.startswith("Scheduled job 'sync' traceback:\nTraceback (most recent")
    assert line.rstrip().endswith("CancelledError: drained")
