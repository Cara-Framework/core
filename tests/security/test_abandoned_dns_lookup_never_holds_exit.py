"""A DNS lookup abandoned at the download deadline must not hold process exit.

``_lookup_before`` ran ``getaddrinfo`` on a ``ThreadPoolExecutor`` worker and
stopped waiting at the deadline. Executor workers are joined by
``concurrent.futures`` at interpreter exit, so during a resolver outage a
worker or API shutdown waited for the resolver to give up (tens of seconds,
past a container's stop grace period). The lookup now runs on a daemon
thread; the deadline and the TimeoutError contract are unchanged.
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

from cara.security.PinnedHTTPSConnection import _lookup_before

_CARA_ROOT = Path(__file__).resolve().parents[2]


def test_a_process_exits_without_waiting_for_an_abandoned_lookup():
    script = textwrap.dedent(
        """
        import socket, time
        from cara.security.PinnedHTTPSConnection import _lookup_before

        socket.getaddrinfo = lambda *a, **k: time.sleep(6)  # a black-holed resolver
        try:
            _lookup_before(time.monotonic() + 0.2)("feed.example.com", 443)
        except TimeoutError:
            print("timed out", flush=True)
        """
    )
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join(
            [str(_CARA_ROOT), os.environ.get("PYTHONPATH", "")]
        ),
    }
    started = time.monotonic()
    done = subprocess.run(
        [sys.executable, "-c", script],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    elapsed = time.monotonic() - started

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "timed out"
    # Before: the exit joined the worker for the full 6 s sleep.
    assert elapsed < 5, f"exit waited {elapsed:.1f}s for the abandoned lookup"


def test_the_answer_and_the_resolver_error_still_reach_the_caller(monkeypatch):
    answer = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))]
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: answer)
    assert _lookup_before(time.monotonic() + 2)("ex.com", 443) == answer

    def outage(*_a, **_k):
        raise socket.gaierror(socket.EAI_AGAIN, "temporary failure")

    monkeypatch.setattr(socket, "getaddrinfo", outage)
    with pytest.raises(socket.gaierror):
        _lookup_before(time.monotonic() + 2)("ex.com", 443)


def test_the_deadline_still_holds(monkeypatch):
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: time.sleep(2))
    started = time.monotonic()
    with pytest.raises(TimeoutError):
        _lookup_before(time.monotonic() + 0.2)("ex.com", 443)
    assert time.monotonic() - started < 1
