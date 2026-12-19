"""``safe_dispatch`` writes the outbox delivery once, never twice.

In async mode ``Bus.dispatch`` commits a ``queue_job_delivery`` row. When the
connection drops after the COMMIT reached the server, the call raises although
the delivery exists. The former retry loop dispatched again under a new
delivery id, so a non-unique job ran twice. Redelivery belongs to the relay.
"""

from __future__ import annotations

import asyncio
import importlib
from types import SimpleNamespace

import pytest

helpers = importlib.import_module("cara.queues.helpers")


class _AmbiguousCommit(ConnectionError):
    """The COMMIT landed; the reply was lost."""


def test_an_ambiguous_outbox_commit_is_not_dispatched_again(monkeypatch) -> None:
    committed: list[dict] = []

    async def dispatch(_job, **kwargs):
        committed.append(kwargs)  # the delivery row is durable now
        raise _AmbiguousCommit("server closed the connection unexpectedly")

    monkeypatch.setattr(helpers, "Bus", SimpleNamespace(dispatch=dispatch))

    with pytest.raises(_AmbiguousCommit):
        asyncio.run(helpers.safe_dispatch(object(), routing_key="orders.high"))

    assert committed == [{"routing_key": "orders.high"}]


def test_max_retries_is_still_accepted_and_does_not_multiply_writes(
    monkeypatch,
) -> None:
    committed: list[dict] = []

    async def dispatch(_job, **kwargs):
        committed.append(kwargs)
        raise _AmbiguousCommit("reply lost")

    monkeypatch.setattr(helpers, "Bus", SimpleNamespace(dispatch=dispatch))

    with pytest.raises(_AmbiguousCommit):
        asyncio.run(helpers.safe_dispatch(object(), delay=5, max_retries=5))

    assert committed == [{"delay": 5}]


def test_a_successful_dispatch_returns_true_after_one_write(monkeypatch) -> None:
    committed: list[dict] = []

    async def dispatch(_job, **kwargs):
        committed.append(kwargs)

    monkeypatch.setattr(helpers, "Bus", SimpleNamespace(dispatch=dispatch))

    assert asyncio.run(helpers.safe_dispatch(object())) is True
    assert committed == [{}]
