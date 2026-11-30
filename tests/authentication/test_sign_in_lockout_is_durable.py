"""The account counter and the account lock outlive the cache.

They lived only in the cache: a flush or failover handed a distributed guess
a fresh budget against an account locked a moment earlier. They are rows of
``sign_in_lockout`` now (``SignInLockoutStore``); the per-source locks and
the in-flight reservations stay in the cache.

The first half drives the real tracker over ``SignInLockoutFake``; the second
proves the store's SQL against Postgres::

    DB_DATABASE=synk_scratch_<label> CARA_RUN_INTEGRATION=1 pytest <this file>
"""

from __future__ import annotations

import importlib
import os
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from cara.authentication import LoginLocked
from cara.testing import CacheFake, SignInLockoutFake

_OWNER = "owner@example.com"


class _Clock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def env(monkeypatch):
    module = importlib.import_module("cara.authentication.LoginAttemptTracker")
    settings = {"app.key": "x" * 48, "security.login_account_lock_failures": 6}
    monkeypatch.setattr(
        module, "config", lambda key, default=None: settings.get(key, default)
    )
    cache = CacheFake()
    lockouts = SignInLockoutFake()
    clock = _Clock()
    monkeypatch.setattr(module, "Cache", cache)
    monkeypatch.setattr(module, "_lockouts", lockouts)
    monkeypatch.setattr(module, "_clock", clock)
    monkeypatch.setattr(module, "Log", SimpleNamespace(warning=lambda *_a, **_k: None))
    token = module._HELD_OUTSIDE_REQUEST.set(None)
    yield SimpleNamespace(
        tracker=module.LoginAttemptTracker, cache=cache, lockouts=lockouts, clock=clock
    )
    module._HELD_OUTSIDE_REQUEST.reset(token)


def _miss_from_three_sources(tracker) -> None:
    for index in range(6):
        tracker.record_failure(_OWNER, f"203.0.113.{index % 3}")


def test_the_account_lock_survives_a_cache_flush(env) -> None:
    _miss_from_three_sources(env.tracker)

    env.cache.flush()

    with pytest.raises(LoginLocked) as refused:
        env.tracker.assert_unlocked(_OWNER, "198.51.100.1")
    assert refused.value.retry_after_seconds == env.tracker._lock_duration_seconds()


def test_the_lock_ends_when_its_time_is_up(env) -> None:
    _miss_from_three_sources(env.tracker)

    env.clock.now += env.tracker._lock_duration_seconds()

    env.tracker.assert_unlocked(_OWNER, "198.51.100.1")


def test_misses_outside_the_window_do_not_add_up(env) -> None:
    for index in range(5):
        env.tracker.record_failure(_OWNER, f"203.0.113.{index}")

    env.clock.now += env.tracker._failure_window_seconds()
    count = env.tracker.record_failure(_OWNER, "203.0.113.9")

    assert count == 1
    env.tracker.assert_unlocked(_OWNER, "198.51.100.1")


def test_a_success_resets_the_account_counter(env) -> None:
    for index in range(5):
        env.tracker.record_failure(_OWNER, f"203.0.113.{index}")

    env.tracker.record_success(_OWNER)

    assert env.tracker.record_failure(_OWNER, "203.0.113.9") == 1


def test_a_password_reset_opens_the_account_lock(env) -> None:
    _miss_from_three_sources(env.tracker)

    env.tracker.clear_lockout(_OWNER)

    env.tracker.assert_unlocked(_OWNER, "198.51.100.1")
    assert env.lockouts.rows == {}


def test_the_prune_takes_only_rows_whose_window_and_lock_ended_long_ago(env) -> None:
    # A locked address, an address with a few misses, and one missed today.
    _miss_from_three_sources(env.tracker)
    env.tracker.record_failure("guess@example.com", "203.0.113.7")
    day = 86_400
    env.clock.now += 30 * day
    env.tracker.record_failure("today@example.com", "203.0.113.8")

    # Thirty days on, the retention has not run out for any of them: the old
    # rows' windows are bounded by the longest window the tracker accepts.
    assert env.tracker.prune_lockouts(30, 100) == 0
    assert len(env.lockouts.rows) == 3

    env.clock.now += day
    assert env.tracker.prune_lockouts(30, 100) == 2
    assert list(env.lockouts.rows) == [env.tracker.identifier_digest("today@example.com")]


def test_the_prune_keeps_a_row_whose_lock_is_recent(env) -> None:
    env.lockouts.rows["d" * 64] = {
        "failures": 0,
        "window_started_at": env.tracker._now() - timedelta(days=90),
        "locked_until": env.tracker._now() - timedelta(days=29),
    }

    assert env.tracker.prune_lockouts(30, 100) == 0
    env.clock.now += 86_400
    assert env.tracker.prune_lockouts(30, 100) == 1


def test_the_prune_refuses_a_retention_under_a_day(env) -> None:
    from cara.exceptions import AuthenticationConfigurationException

    with pytest.raises(AuthenticationConfigurationException):
        env.tracker.prune_lockouts(0, 100)


def test_a_failure_window_past_a_day_is_refused(env, monkeypatch) -> None:
    from cara.authentication import SignInLockoutStore
    from cara.exceptions import AuthenticationConfigurationException

    module = importlib.import_module("cara.authentication.LoginAttemptTracker")
    settings = {"security.login_failure_window_seconds": 86_401}
    monkeypatch.setattr(
        module, "config", lambda key, default=None: settings.get(key, default)
    )

    with pytest.raises(AuthenticationConfigurationException):
        env.tracker._failure_window_seconds()
    settings["security.login_failure_window_seconds"] = (
        SignInLockoutStore.MAX_WINDOW_SECONDS
    )
    assert env.tracker._failure_window_seconds() == 86_400


# ── The store's SQL, against Postgres ────────────────────────────────

_integration = pytest.mark.skipif(
    os.getenv("CARA_RUN_INTEGRATION") != "1"
    or not os.getenv("DB_DATABASE", "").startswith("synk_scratch_"),
    reason="set CARA_RUN_INTEGRATION=1 and DB_DATABASE named synk_scratch_*",
)

_DIGEST = "a" * 64
_PRUNE_DIGESTS = {
    "ended": "b" * 64,
    "lock_recent": "c" * 64,
    "window_recent": "e" * 64,
    "never_locked_recent": "f" * 64,
}
_T0 = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)


@pytest.fixture
def store():
    from cara.authentication import SignInLockoutStore
    from cara.eloquent.DatabaseManager import DatabaseManager
    from cara.testing.FacadeSwap import swap

    manager = DatabaseManager(
        "default",
        {
            "default": {
                "driver": "postgres",
                "host": os.getenv("DB_HOST", "localhost"),
                "database": os.environ["DB_DATABASE"],
                "user": os.getenv("DB_USERNAME") or os.getenv("USER"),
                "password": os.getenv("DB_PASSWORD", ""),
                "port": int(os.getenv("DB_PORT", "5432")),
                "prefix": "",
            }
        },
    )

    def scrub() -> None:
        manager.statement(
            "DELETE FROM sign_in_lockout WHERE email_digest = ANY(%s)",
            ([_DIGEST, *_PRUNE_DIGESTS.values()],),
        )

    with swap("DB", manager):
        scrub()
        try:
            yield SignInLockoutStore()
        finally:
            scrub()


def _fail(store, now, *, limit=3):
    return store.record_failure(
        _DIGEST, now, window_seconds=600, lock_failures=limit, lock_seconds=3600
    )


@_integration
def test_store_counts_and_locks_at_the_threshold(store) -> None:
    assert _fail(store, _T0) == (1, None)
    assert _fail(store, _T0 + timedelta(seconds=1))[0] == 2
    count, locked_until = _fail(store, _T0 + timedelta(seconds=2))

    assert count == 3
    assert locked_until == _T0 + timedelta(seconds=3602)
    assert store.locked_until(_DIGEST, _T0 + timedelta(seconds=3)) == locked_until
    assert store.locked_until(_DIGEST, locked_until) is None
    assert store.failures(_DIGEST, _T0 + timedelta(seconds=3), 600) == 3


@_integration
def test_store_restarts_an_ended_window(store) -> None:
    _fail(store, _T0)
    _fail(store, _T0)

    later = _T0 + timedelta(seconds=600)
    assert store.failures(_DIGEST, later, 600) == 0
    assert _fail(store, later) == (1, None)
    assert store.failures(_DIGEST, later, 600) == 1


@_integration
def test_store_success_forgives_misses_but_keeps_a_live_lock(store) -> None:
    _fail(store, _T0)
    store.record_success(_DIGEST, _T0)
    assert store.failures(_DIGEST, _T0, 600) == 0

    for _ in range(3):
        _fail(store, _T0)
    store.record_success(_DIGEST, _T0)
    assert store.failures(_DIGEST, _T0, 600) == 0
    assert store.locked_until(_DIGEST, _T0) is not None

    store.clear(_DIGEST)
    assert store.locked_until(_DIGEST, _T0) is None


@_integration
def test_store_prunes_in_batches_only_rows_ended_before_the_cut(store) -> None:
    from cara.facades import DB

    cut = _T0
    day = timedelta(days=1)
    rows = {
        # Window and lock both ended before the cut: pruned.
        "ended": (cut - 3 * day, cut - 2 * day),
        # The lock ended after the cut: kept.
        "lock_recent": (cut - 3 * day, cut + timedelta(seconds=1)),
        # The window may still have been open at the cut: kept.
        "window_recent": (cut - day + timedelta(seconds=1), None),
        # Never locked, window started long enough before the cut: pruned.
        "never_locked_recent": (cut - day, None),
    }
    for name, (started, locked_until) in rows.items():
        DB.statement(
            "INSERT INTO sign_in_lockout (email_digest, failures, window_started_at, "
            "locked_until, created_at, updated_at) VALUES (%s, 3, %s, %s, %s, %s)",
            (_PRUNE_DIGESTS[name], started, locked_until, started, started),
        )

    assert store.prune_expired(cut, 1) == 1
    assert store.prune_expired(cut, 1) == 1
    assert store.prune_expired(cut, 1) == 0

    left = {
        row["email_digest"]
        for row in DB.select(
            "SELECT email_digest FROM sign_in_lockout WHERE email_digest = ANY(%s)",
            (list(_PRUNE_DIGESTS.values()),),
        )
    }
    assert left == {_PRUNE_DIGESTS["lock_recent"], _PRUNE_DIGESTS["window_recent"]}


def test_store_refuses_a_batch_out_of_bounds() -> None:
    from cara.authentication import SignInLockoutStore

    with pytest.raises(ValueError):
        SignInLockoutStore().prune_expired(_T0, 0)
    with pytest.raises(ValueError):
        SignInLockoutStore().prune_expired(_T0, SignInLockoutStore.MAX_PRUNE_BATCH + 1)
