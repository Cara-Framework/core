"""Scheduler-level ``without_overlapping`` — flag, mutex and release.

Three separate seams have to hold or the protection is a no-op:

1. ``ScheduleBuilder.without_overlapping()`` must land the flag in
   ``options``, the dict the driver actually receives — stashing it on
   the builder instance only made this a silent no-op for years.
2. It must be set BEFORE the terminal ``.interval()`` / ``.daily()`` /
   ``.cron()`` call, because that call is what dispatches ``options``
   to the driver. A flag set afterwards reaches nothing.
3. ``APSchedulerDriver`` must wrap the callback in the cache mutex —
   acquired with a unique owner token and released via
   compare-and-delete on BOTH the success and the exception path.
   A run that crashes without releasing wedges the slot until the TTL
   lapses; a release without the owner fence deletes a PEER's freshly
   acquired lock and lets a third copy start.

APScheduler's own ``max_instances`` only guards same-process re-entry,
so this cache mutex is the only thing standing between a multi-process
scheduler deployment and every pod firing the same entry at the same
wall-clock minute.

No real scheduler is started: the wrapper and the registration are
cara's code, the engine is not, and cara declares no apscheduler
dependency (see ``tests/scheduling/test_scheduler_trigger_parsing.py``).
"""

from __future__ import annotations

import asyncio
import importlib
import threading
from typing import Any

import pytest

from cara.queues import JobThrottledException
from cara.scheduling.drivers.APSchedulerDriver import APSchedulerDriver
from cara.scheduling.ScheduleBuilder import ScheduleBuilder
from cara.testing.fakes.CacheFake import CacheFake

# The MODULE, not the class the ``drivers`` barrel exports under the same
# name — the mutex reads its ``Cache`` / ``Log`` bindings as module
# globals, so the fake has to be installed there.
driver_module = importlib.import_module("cara.scheduling.drivers.APSchedulerDriver")
# The mutex lives in its own module; the driver only wires it in.
lock_module = importlib.import_module("cara.scheduling.drivers._OverlapLock")
heartbeat_module = importlib.import_module("cara.queues.LeaseHeartbeat")
_wrap_without_overlapping = lock_module._wrap_without_overlapping


class _SilentLog:
    """Swallows the driver's skip/registration logging.

    The ``Log`` facade resolves through the application container, which
    a framework unit test does not boot. Replacing the module binding
    keeps the assertion about locking rather than about logging.
    """

    @staticmethod
    def info(*_args, **_kwargs) -> None:
        """Discard an info line."""
        return None

    @staticmethod
    def error(*_args, **_kwargs) -> None:
        """Discard an error line."""
        return None

    @staticmethod
    def warning(*_args, **_kwargs) -> None:
        """Discard a warning line."""
        return None


@pytest.fixture
def cache(monkeypatch) -> CacheFake:
    """Serve the driver module's ``Cache`` facade from an in-memory fake.

    ``CacheFake.add`` is put-if-absent and ``forget_if`` is
    compare-and-delete — the same two primitives the Redis driver
    provides atomically, so the owner fence is exercised for real.
    """
    fake = CacheFake()
    monkeypatch.setattr(lock_module, "_Cache", fake)
    monkeypatch.setattr(lock_module, "Log", _SilentLog)
    monkeypatch.setattr(heartbeat_module, "Log", _SilentLog)
    monkeypatch.setattr(driver_module, "Log", _SilentLog)
    return fake


class _RecordingDriver:
    """Captures whatever a terminal trigger call hands to the driver."""

    def __init__(self) -> None:
        """Start with an empty call log."""
        self.calls: list[dict[str, Any]] = []

    def schedule_job(
        self,
        identifier: str,
        callback: Any,
        schedule_spec: dict[str, Any],
        options: dict[str, Any],
    ) -> None:
        """Record one registration, snapshotting ``options`` by value."""
        self.calls.append(
            {
                "identifier": identifier,
                "callback": callback,
                "schedule_spec": dict(schedule_spec),
                "options": dict(options or {}),
            }
        )


class _EngineFreeDriver(APSchedulerDriver):
    """The real driver with its engine and trigger construction stubbed.

    ``schedule_job`` — including the instrumentation and mutex wrapping
    that is the subject here — runs unmodified.
    """

    def _create_scheduler(self):
        """Return an inert stand-in for the APScheduler engine."""

        class _Inert:
            running = False

            @staticmethod
            def remove_job(**_kwargs) -> None:
                return None

        return _Inert()

    def _build_trigger(self, spec):
        """Skip APScheduler entirely — the spec stands in for the trigger."""
        return spec


# ── ScheduleBuilder: the flag has to reach the driver's options ───────


class TestBuilderPropagatesTheFlag:
    """``options`` is the only channel the driver reads."""

    def test_flag_and_timeout_land_in_driver_options(self) -> None:
        """Both keys, on the terminal call, with the operator's timeout."""
        driver = _RecordingDriver()
        builder = ScheduleBuilder(driver, "send:digest", lambda: None, options={})

        builder.without_overlapping(timeout=900).daily(hour=2)

        assert driver.calls, "the terminal .daily() never called schedule_job"
        options = driver.calls[0]["options"]
        assert options.get("without_overlapping") is True
        assert options.get("lock_timeout") == 900

    def test_absent_flag_leaves_the_option_unset(self) -> None:
        """Default-off: enabling it implicitly would change every entry."""
        driver = _RecordingDriver()

        ScheduleBuilder(driver, "send:digest", lambda: None, options={}).daily(hour=2)

        assert driver.calls[0]["options"].get("without_overlapping") in (None, False)

    def test_flag_set_after_the_terminal_call_reaches_nothing(self) -> None:
        """The terminal trigger call dispatches ``options`` immediately.

        Pinned because the fluent API reads as if order did not matter:
        ``.daily(hour=2).without_overlapping()`` returns ``self`` and
        looks configured, but the registration already happened with
        the unprotected options dict.
        """
        driver = _RecordingDriver()
        builder = ScheduleBuilder(driver, "send:digest", lambda: None, options={})

        builder.daily(hour=2).without_overlapping(timeout=900)

        assert len(driver.calls) == 1
        assert driver.calls[0]["options"].get("without_overlapping") in (None, False)


# ── Driver: the option decides whether the callback gets wrapped ──────


class TestDriverWrapsOnlyWhenAsked:
    """The registered callable is what the engine will fire."""

    def _registered_callback(self, driver: _EngineFreeDriver) -> Any:
        """The single callable in the driver's registry."""
        assert len(driver._job_registry) == 1
        return driver._job_registry[0][1]

    def test_flagged_job_is_wrapped_in_the_mutex(self, cache) -> None:
        """A held lock must stop the registered callable from running."""
        ran: list[str] = []
        driver = _EngineFreeDriver()

        driver.schedule_job(
            "sweep:inbox",
            lambda: ran.append("hit"),
            {"type": "interval", "seconds": 30},
            {"silent": True, "without_overlapping": True, "lock_timeout": 60},
        )
        cache.add("scheduler:lock:sweep:inbox", "peer-owner", 60)

        assert self._registered_callback(driver)() is None
        assert ran == []

    def test_unflagged_job_is_not_wrapped(self, cache) -> None:
        """No flag, no lock — an unrelated key must not gate the run."""
        ran: list[str] = []
        driver = _EngineFreeDriver()

        driver.schedule_job(
            "sweep:inbox",
            lambda: ran.append("hit"),
            {"type": "interval", "seconds": 30},
            {"silent": True},
        )
        cache.add("scheduler:lock:sweep:inbox", "peer-owner", 60)

        self._registered_callback(driver)()
        assert ran == ["hit"]

    def test_lock_timeout_defaults_to_one_day(self, cache, monkeypatch) -> None:
        """A flagged entry with no explicit timeout holds its lock for at
        most a day (the documented fallback), on a lease it renews: a holder
        that dies mid-run frees the slot within that lease."""
        observed: list[int | None] = []
        ceilings: list[int] = []
        wrap = lock_module._wrap_without_overlapping

        def _recording_wrap(identifier, callback, lock_timeout):
            ceilings.append(lock_timeout)
            return wrap(identifier, callback, lock_timeout)

        monkeypatch.setattr(driver_module, "_wrap_without_overlapping", _recording_wrap)
        driver = _EngineFreeDriver()

        driver.schedule_job(
            "sweep:inbox",
            lambda: observed.append(cache.ttl_of("scheduler:lock:sweep:inbox")),
            {"type": "interval", "seconds": 30},
            {"silent": True, "without_overlapping": True},
        )
        self._registered_callback(driver)()

        assert ceilings == [86400]
        assert observed == [lock_module.OVERLAP_LEASE_SECONDS]


# ── The mutex wrapper itself ──────────────────────────────────────────


class TestSyncWrapper:
    """Synchronous callbacks — the common scheduled-job shape."""

    def test_a_free_slot_runs_and_releases(self, cache) -> None:
        """Releasing on success is what lets the NEXT tick run at all."""
        ran: list[str] = []

        def _callback() -> str:
            ran.append("hit")
            return "ok"

        wrapped = _wrap_without_overlapping("job:free", _callback, lock_timeout=60)

        assert wrapped() == "ok"
        assert ran == ["hit"]
        assert not cache.has("scheduler:lock:job:free")

    def test_a_held_slot_skips_without_running(self, cache) -> None:
        """Laravel semantics: the contended run is skipped, not queued. The
        skip is the refusal every gate raises, so the instrumentation counts
        it and a catch-up entry keeps the fire owed."""
        ran: list[str] = []
        cache.add("scheduler:lock:job:held", "peer-owner", 60)

        wrapped = _wrap_without_overlapping(
            "job:held", lambda: ran.append("hit"), lock_timeout=60
        )

        with pytest.raises(JobThrottledException):
            wrapped()
        assert ran == []
        assert cache.get("scheduler:lock:job:held") == "peer-owner"

    def test_the_lock_is_taken_for_one_lease_not_the_whole_timeout(self, cache) -> None:
        """A killed holder frees the entry within one lease. Taken for the
        whole ``lock_timeout`` (a day by default), its lock kept every later
        fire refused until the day was over."""
        observed: list[int | None] = []

        wrapped = _wrap_without_overlapping(
            "job:ttl",
            lambda: observed.append(cache.ttl_of("scheduler:lock:job:ttl")),
            lock_timeout=86400,
        )
        wrapped()

        assert observed == [lock_module.OVERLAP_LEASE_SECONDS]

    def test_a_timeout_shorter_than_the_lease_is_the_whole_hold(self, cache) -> None:
        observed: list[int | None] = []

        wrapped = _wrap_without_overlapping(
            "job:short",
            lambda: observed.append(cache.ttl_of("scheduler:lock:job:short")),
            lock_timeout=45,
        )
        wrapped()

        assert observed == [45]

    def test_a_running_body_keeps_renewing_its_lock(self, cache, monkeypatch) -> None:
        """The lock of a body that outruns one lease is still its own: the
        heartbeat renews it with the owner's token while the body runs."""
        monkeypatch.setattr(lock_module, "OVERLAP_LEASE_SECONDS", 1)
        key = "scheduler:lock:job:long"
        renewed = threading.Event()
        renewals: list[Any] = []
        touch_if = cache.touch_if

        def _recording_touch_if(lock_key, owner, ttl):
            landed = touch_if(lock_key, owner, ttl)
            renewals.append((lock_key, owner, ttl, landed))
            renewed.set()
            return landed

        monkeypatch.setattr(cache, "touch_if", _recording_touch_if)
        owners: list[Any] = []

        def _long_body() -> None:
            owners.append(cache.get(key))
            assert renewed.wait(5), "the lock was never renewed while the body ran"

        _wrap_without_overlapping("job:long", _long_body, lock_timeout=3600)()

        assert renewals[0] == (key, owners[0], 1, True)
        assert not cache.has(key)

    def test_renewal_stops_once_the_run_has_held_the_lock_for_its_timeout(
        self, cache, monkeypatch
    ) -> None:
        """``lock_timeout`` caps one run's hold: a wedged body cannot keep
        its entry dark for ever."""
        clock = [1000.0]
        monkeypatch.setattr(lock_module._time, "monotonic", lambda: clock[0])
        touched: list[Any] = []
        monkeypatch.setattr(
            cache, "touch_if", lambda *a: touched.append(a) or True, raising=True
        )
        captured: dict[str, Any] = {}

        class _Heartbeat:
            def __init__(self, name, *, lease_seconds, renew) -> None:
                captured.update(name=name, lease_seconds=lease_seconds, renew=renew)

            def start(self):
                return self

            def stop(self) -> None:
                captured["stopped"] = True

        monkeypatch.setattr(lock_module, "LeaseHeartbeat", _Heartbeat)
        verdicts: list[bool] = []

        def _wedged() -> None:
            verdicts.append(captured["renew"]())
            clock[0] += 600
            verdicts.append(captured["renew"]())

        _wrap_without_overlapping("job:wedged", _wedged, lock_timeout=600)()

        assert verdicts == [True, False]
        assert len(touched) == 1
        assert captured["lease_seconds"] == lock_module.OVERLAP_LEASE_SECONDS
        assert captured["stopped"] is True

    def test_the_last_renewal_lands_the_expiry_at_the_ceiling(
        self, cache, monkeypatch
    ) -> None:
        """A renewal near the end is granted only what is left of
        ``lock_timeout``: the key never outlives the ceiling by a lease."""
        clock = [1000.0]
        monkeypatch.setattr(lock_module._time, "monotonic", lambda: clock[0])
        ttls: list[int] = []
        monkeypatch.setattr(
            cache, "touch_if", lambda _k, _o, ttl: ttls.append(ttl) or True
        )
        captured: dict[str, Any] = {}

        class _Heartbeat:
            def __init__(self, name, *, lease_seconds, renew) -> None:
                captured["renew"] = renew

            def start(self):
                return self

            def stop(self) -> None:
                return None

        monkeypatch.setattr(lock_module, "LeaseHeartbeat", _Heartbeat)

        def _near_the_end() -> None:
            clock[0] += 600 - 30.5
            captured["renew"]()

        _wrap_without_overlapping("job:ceiling", _near_the_end, lock_timeout=600)()

        # 30.5 s were left: the expiry lands inside the ceiling, not a
        # full lease (120 s) past it.
        assert ttls == [30]

    def test_a_renewal_never_extends_a_peers_lock(self, cache, monkeypatch) -> None:
        """Our lock lapsed and a peer took the slot: the renewal is a
        compare-and-touch on our token, so it misses and stops."""
        key = "scheduler:lock:job:lapsed"
        captured: dict[str, Any] = {}

        class _Heartbeat:
            def __init__(self, name, *, lease_seconds, renew) -> None:
                captured["renew"] = renew

            def start(self):
                return self

            def stop(self) -> None:
                return None

        monkeypatch.setattr(lock_module, "LeaseHeartbeat", _Heartbeat)
        verdicts: list[bool] = []

        def _lapsed() -> None:
            cache.forget(key)
            cache.add(key, "peer-owner", 7)
            verdicts.append(captured["renew"]())

        _wrap_without_overlapping("job:lapsed", _lapsed, lock_timeout=3600)()

        assert verdicts == [False]
        assert cache.ttl_of(key) == 7
        assert cache.get(key) == "peer-owner"

    def test_a_crashed_run_still_releases(self, cache) -> None:
        """Otherwise one exception silences the schedule until the TTL
        lapses — up to a full day on the default timeout."""

        def _boom() -> None:
            raise RuntimeError("kaboom")

        wrapped = _wrap_without_overlapping("job:crashy", _boom, lock_timeout=60)

        with pytest.raises(RuntimeError):
            wrapped()
        assert not cache.has("scheduler:lock:job:crashy")

    def test_release_is_owner_fenced(self, cache) -> None:
        """The finishing run must not delete a peer's lock.

        Scenario: our TTL lapsed mid-run, a peer re-acquired with its
        own token, and only then did we finish. A bare ``forget`` would
        drop the peer's lock and let a THIRD copy start while two were
        already running; ``forget_if`` compares the owner first.
        """
        key = "scheduler:lock:job:overrun"

        def _overrunning() -> str:
            cache.forget(key)
            assert cache.add(key, "peer-owner", 60) is True
            return "did-work"

        wrapped = _wrap_without_overlapping("job:overrun", _overrunning, lock_timeout=60)

        assert wrapped() == "did-work"
        assert cache.get(key) == "peer-owner"

    def test_each_fire_uses_a_distinct_owner_token(self, cache) -> None:
        """A shared constant owner would make the fence decorative."""
        seen: list[Any] = []

        wrapped = _wrap_without_overlapping(
            "job:owner",
            lambda: seen.append(cache.get("scheduler:lock:job:owner")),
            lock_timeout=60,
        )
        wrapped()
        wrapped()

        assert len(seen) == 2
        assert seen[0] != seen[1]


class TestAsyncWrapper:
    """A coroutine callback reaches the mutex already run to completion.

    ``schedule_job`` turns an async callable into a sync one before any
    wrapper sees it (the engine's executors drop a returned coroutine), so
    the mutex has one path and the same contract holds for both.
    """

    @staticmethod
    def _locked(identifier: str, callback) -> Any:
        return _wrap_without_overlapping(
            identifier,
            driver_module._run_to_completion(identifier, callback),
            lock_timeout=60,
        )

    def test_a_free_slot_runs_and_releases(self, cache) -> None:
        """The coroutine is awaited, not returned."""
        ran: list[str] = []

        async def _callback() -> str:
            await asyncio.sleep(0)
            ran.append("hit")
            return "async-ok"

        wrapped = self._locked("job:async", _callback)

        assert wrapped() == "async-ok"
        assert ran == ["hit"]
        assert not cache.has("scheduler:lock:job:async")

    def test_a_held_slot_skips_without_running(self, cache) -> None:
        ran: list[str] = []

        async def _callback() -> str:
            ran.append("hit")
            return "async-ok"

        cache.add("scheduler:lock:job:async-held", "peer-owner", 60)
        wrapped = self._locked("job:async-held", _callback)

        with pytest.raises(JobThrottledException):
            wrapped()
        assert ran == []

    def test_a_crashed_run_still_releases(self, cache) -> None:
        """Same finally-branch guarantee as the sync wrapper."""

        async def _boom() -> None:
            raise RuntimeError("kaboom")

        wrapped = self._locked("job:async-crashy", _boom)

        with pytest.raises(RuntimeError):
            wrapped()
        assert not cache.has("scheduler:lock:job:async-crashy")
