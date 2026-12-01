"""A fresh idempotent run asks the cache five times, and leaves no counter behind.

Measured 2026-11-13 (1,000,000-job burst, scratch stack): every worker job
paid 11 Redis round trips, six of them the idempotency gate — result
EXISTS, lock EXISTS, fence INCR (an EVAL), lock SET NX, result SET, lock
release (an EVAL). Two of those bought nothing:

* the lock EXISTS before the acquire: ``Cache.add`` (SET NX) answers the
  same question atomically, and a lost race already takes the same branch;
* the ``job_fence:`` counter: its number was written into the lock value
  and never read by anything. The release and the renewal compare the
  whole owner payload, whose random ``owner`` already makes it unique, so
  a lapsed owner can never delete or extend the next one's lease without
  it. It cost one round trip per job and one key per job identity held
  for seven days — a million distinct jobs left a million counters in a
  ``noeviction`` Redis.

The count is five, not the four that measurement left, since 2026-11-23: the
lease winner reads the result once more. Without that read a duplicate whose
first read missed, and whose ``SET NX`` landed just after the owner cached its
result and released, ran the body a second time (see
``test_idempotency_lease_winner_rereads_result``). The first read is one
``GET`` (it was ``EXISTS``; a hit used to cost ``EXISTS`` + ``GET``).
"""

from __future__ import annotations

import asyncio
import sys

import pytest

from cara.exceptions import IdempotencyOverlapException
from cara.queues.idempotency import MakesIdempotentBase
from cara.queues.LeaseHeartbeat import LeaseHeartbeat
from cara.testing.fakes.CacheFake import CacheFake

orchestrator = sys.modules["cara.queues.idempotency.MakesIdempotentBase"]


class _CountingCache(CacheFake):
    def __init__(self) -> None:
        super().__init__()
        self.calls: list[tuple[str, str]] = []

    def has(self, key):
        self.calls.append(("has", key.split(":")[0]))
        return super().has(key)

    def get(self, key, default=None, *, strict=True):
        self.calls.append(("get", key.split(":")[0]))
        return super().get(key, default, strict=strict)

    def add(self, key, value, ttl=None):
        self.calls.append(("add", key.split(":")[0]))
        return super().add(key, value, ttl)

    def put(self, key, value, ttl=None, **kwargs):
        self.calls.append(("put", key.split(":")[0]))
        return super().put(key, value, ttl, **kwargs)

    def increment(self, key, amount=1, ttl=None):
        self.calls.append(("increment", key.split(":")[0]))
        return super().increment(key, amount, ttl)

    def forget_if(self, key, expected_value):
        self.calls.append(("forget_if", key.split(":")[0]))
        return super().forget_if(key, expected_value)


@pytest.fixture
def cache(monkeypatch):
    fake = _CountingCache()
    monkeypatch.setattr(orchestrator, "Cache", fake)
    yield fake
    for heartbeat in LeaseHeartbeat.live():
        heartbeat.stop()


class _Push(MakesIdempotentBase):
    idempotency_params = ("task_id",)

    def __init__(self, task_id: int = 7) -> None:
        super().__init__()
        self.task_id = task_id


def test_a_fresh_run_asks_the_cache_five_times(cache):
    async def body():
        return "pushed"

    assert asyncio.run(_Push().wrap_with_idempotency(body)) == "pushed"

    # Five, deliberately: the second ``get`` is the lease winner's re-read,
    # the one round trip that stops a job that finished between the first
    # read and the acquire from running twice. Do not "optimise" it away.
    assert cache.calls == [
        ("get", "job_result"),
        ("add", "job_lock"),
        ("get", "job_result"),
        ("put", "job_result"),
        ("forget_if", "job_lock"),
    ]


def test_a_duplicate_of_a_finished_run_asks_the_cache_once(cache):
    async def body():
        return "pushed"

    asyncio.run(_Push().wrap_with_idempotency(body))
    cache.calls.clear()

    async def never():
        raise AssertionError("a completed result let the duplicate run")

    assert asyncio.run(_Push().wrap_with_idempotency(never)) == "pushed"

    # One GET answers "is it done" and carries the result: it was EXISTS
    # followed by GET, two round trips for every duplicate dispatch.
    assert cache.calls == [("get", "job_result")]


def test_an_overlap_asks_the_cache_twice_and_never_polls(cache, monkeypatch):
    """Since 2026-12-01 an overlap is put back behind its owner, not parked
    on it: one result GET, one lost SET NX, then the throttle. The old
    waiter polled the result every five seconds for up to five minutes and
    held its worker slot the whole time."""
    owner = _Push()
    owner._idempotency_key = owner.generate_idempotency_key()
    assert owner.acquire_job_lock() is True
    cache.calls.clear()

    async def _no_sleep(_seconds):
        raise AssertionError("an overlap waited on its owner")

    monkeypatch.setattr(orchestrator.asyncio, "sleep", _no_sleep)

    async def never():
        raise AssertionError("a held lease let a second run in")

    with pytest.raises(IdempotencyOverlapException):
        asyncio.run(_Push().wrap_with_idempotency(never))
    assert cache.calls == [("get", "job_result"), ("add", "job_lock")]
    owner.release_job_lock()


def test_a_run_leaves_no_counter_behind(cache):
    async def body():
        return "pushed"

    asyncio.run(_Push().wrap_with_idempotency(body))

    assert not any(key.startswith("job_fence:") for key in cache.all()), cache.all()


def test_a_held_lease_still_turns_the_second_run_away(cache):
    owner = _Push()
    owner._idempotency_key = owner.generate_idempotency_key()
    assert owner.acquire_job_lock() is True

    async def never():
        raise AssertionError("a held lease let a second run in")

    # Turned away as a throttle, never answered with None: a None return is
    # settled as completed although this dispatch did no work.
    with pytest.raises(IdempotencyOverlapException):
        asyncio.run(_Push().wrap_with_idempotency(never))
    owner.release_job_lock()


def test_the_lease_release_is_still_owner_fenced(cache):
    first = _Push()
    first._idempotency_key = first.generate_idempotency_key()
    assert first.acquire_job_lock() is True
    key = first._lock_key()
    # The first lease lapsed and the next run took the key.
    cache.forget(key)
    second = _Push()
    second._idempotency_key = second.generate_idempotency_key()
    assert second.acquire_job_lock() is True

    first.release_job_lock()

    assert cache.has(key), "a lapsed owner deleted the next owner's lease"
    second.release_job_lock()
