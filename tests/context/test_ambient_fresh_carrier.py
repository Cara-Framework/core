"""A carrier's ``fresh`` value: what a unit consumed off the queue starts with.

A carrier whose value the unit itself fills in (the cause frame a job writes
its events into and hands on to what it dispatches) needs a value on the far
side of a hop even when the dispatcher held none. ``restored`` gives it
``fresh()`` on a hop (``captured`` is a dict), never on the inline path
(``captured`` is None: the job runs in the caller's live context), and never
over a value that was carried.
"""

from __future__ import annotations

from contextvars import ContextVar

import pytest

from cara.context.Ambient import Ambient

_FRAME: ContextVar[dict | None] = ContextVar("ambient_test_fresh", default=None)


@pytest.fixture(autouse=True)
def _carrier(monkeypatch):
    monkeypatch.setattr(Ambient, "_carriers", {})
    Ambient.register(
        "frame",
        _FRAME,
        encode=lambda value: value,
        decode=lambda raw: dict(raw),
        fresh=lambda: {"fresh": True},
    )


def test_a_hop_that_carried_nothing_starts_fresh():
    with Ambient.restored({}):
        assert _FRAME.get() == {"fresh": True}
    assert _FRAME.get() is None


def test_each_unit_gets_its_own_fresh_value():
    with Ambient.restored({}):
        first = _FRAME.get()
    with Ambient.restored({}):
        assert _FRAME.get() is not first


def test_a_carried_value_wins():
    with Ambient.restored({"frame": {"carried": 1}}):
        assert _FRAME.get() == {"carried": 1}


def test_an_undecodable_value_starts_fresh():
    with Ambient.restored({"frame": 7}):
        assert _FRAME.get() == {"fresh": True}


def test_the_inline_path_keeps_the_callers_value():
    token = _FRAME.set({"caller": 1})
    try:
        with Ambient.restored(None):
            assert _FRAME.get() == {"caller": 1}
    finally:
        _FRAME.reset(token)
