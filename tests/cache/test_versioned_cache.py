"""Tests for the VersionedCache version-key stamp primitive.

Pins the two invariants the version-key pattern depends on:

* ``read()`` goes through ``Cache.stamp(key, 0, ttl)`` — never
  ``Cache.get`` (which can't decode an INCRBY-written counter under the
  Redis driver) and never ``Cache.increment`` (which recreates a lapsed
  key at 0),
* ``bump()`` is ``Cache.stamp(key, 1, ttl)`` (atomic INCRBY, no
  read-modify-write TOCTOU),
* a callable TTL is resolved at call time, not at construction,
* on every real backend a stamp that expired or was evicted comes back
  ABOVE every number it held, so an entry written under an old number is
  never served again.
"""

from __future__ import annotations

import os
import time
from unittest.mock import MagicMock, patch

import pytest

from cara.cache import VersionedCache
from cara.cache.drivers import FileCacheDriver, RedisCacheDriver
from cara.testing.fakes.CacheFake import CacheFake

_KEY = b"versioned-cache-signing-key-32-bytes"


def test_read_uses_stamp_zero():
    cache = MagicMock()
    cache.stamp.return_value = 0
    with patch("cara.cache.VersionedCache.Cache", cache):
        stamp = VersionedCache("brand:version", 3600).read()
    assert stamp == 0
    cache.stamp.assert_called_once_with("brand:version", 0, 3600)
    cache.get.assert_not_called()


def test_bump_uses_stamp_one():
    cache = MagicMock()
    cache.stamp.return_value = 7
    with patch("cara.cache.VersionedCache.Cache", cache):
        stamp = VersionedCache("brand:version", 3600).bump()
    assert stamp == 7
    cache.stamp.assert_called_once_with("brand:version", 1, 3600)


def test_callable_ttl_resolved_at_call_time():
    cache = MagicMock()
    cache.stamp.return_value = 1
    ttl_values = iter([100, 200])
    vc = VersionedCache("k", lambda: next(ttl_values))
    with patch("cara.cache.VersionedCache.Cache", cache):
        vc.read()
        vc.bump()
    assert cache.stamp.call_args_list[0].args == ("k", 0, 100)
    assert cache.stamp.call_args_list[1].args == ("k", 1, 200)


def test_read_or_none_answers_none_on_cache_fault_not_zero():
    cache = MagicMock()
    cache.stamp.side_effect = ConnectionError("redis down")
    with patch("cara.cache.VersionedCache.Cache", cache):
        assert VersionedCache("k", 60).read_or_none() is None


def test_try_bump_swallows_cache_fault():
    cache = MagicMock()
    cache.stamp.side_effect = ConnectionError("redis down")
    with patch("cara.cache.VersionedCache.Cache", cache):
        assert VersionedCache("k", 60).try_bump() is None


def test_remember_bypasses_cache_when_stamp_unreadable():
    cache = MagicMock()
    cache.stamp.side_effect = ConnectionError("redis down")
    with patch("cara.cache.VersionedCache.Cache", cache):
        value = VersionedCache("k", 60).remember(
            lambda v: f"page:v{v}", 30, lambda: "fresh"
        )
    assert value == "fresh"
    cache.remember.assert_not_called()


def test_remember_keys_by_stamp_and_is_not_strict():
    cache = MagicMock()
    cache.stamp.return_value = 4
    cache.remember.return_value = "cached"
    with patch("cara.cache.VersionedCache.Cache", cache):
        value = VersionedCache("k", 60).remember(lambda v: f"page:v{v}", 30, lambda: "x")
    assert value == "cached"
    args, kwargs = cache.remember.call_args
    assert args[0] == "page:v4" and args[1] == 30
    assert kwargs == {"strict": False}


# ── The losing scenario on the real backends ─────────────────────────────
# A stamp lived a fixed TTL from first touch and was recreated at 0 by
# ``increment`` once it lapsed or was evicted. An entry written under v0 just
# before a bump (entries live 30-60 s) was then served again as current.


def test_a_lapsed_stamp_never_reissues_a_number_on_the_file_driver(tmp_path) -> None:
    from cara.testing import facade_swap

    driver = FileCacheDriver(str(tmp_path), signing_key=_KEY)
    stamp = VersionedCache("billing:state:ver:9", 1)
    with facade_swap.swap("cache", driver):
        before = stamp.read()
        driver.put(f"billing:state:v{before}:9", "pre-transition", ttl=60)
        bumped = stamp.bump()
        time.sleep(1.1)  # the stamp's own TTL lapses; the v{before} entry lives on

        after = stamp.read()

    assert after > bumped > before
    assert driver.get(f"billing:state:v{after}:9") is None


def test_an_evicted_stamp_never_reissues_a_number_on_the_file_driver(tmp_path) -> None:
    driver = FileCacheDriver(str(tmp_path), signing_key=_KEY)
    first = driver.stamp("notifications:index:ver:7:70", 0, 3600)
    for _ in range(3):
        driver.stamp("notifications:index:ver:7:70", 1, 3600)

    driver.forget_pattern("notifications:*")

    assert driver.stamp("notifications:index:ver:7:70", 0, 3600) > first + 3


def test_the_fake_moves_a_forgotten_stamp_forward() -> None:
    fake = CacheFake()
    assert fake.stamp("k", 0, 60) == 0
    assert fake.stamp("k", 1, 60) == 1

    fake.forget_pattern("*")

    assert fake.stamp("k", 0, 60) == 2
    assert fake.ttl("k") == 60


def test_plain_counters_still_restart_at_zero(tmp_path) -> None:
    """Rate-limit windows keep their own semantics: only stamps are seeded."""
    driver = FileCacheDriver(str(tmp_path), signing_key=_KEY)
    assert driver.increment("rate:user:7", 1, 60) == 1
    driver.forget("rate:user:7")
    assert driver.increment("rate:user:7", 1, 60) == 1


@pytest.fixture
def redis_driver():
    # Only the private Redis ``scripts/test-env.sh`` starts (TEST_RUN_DIR is
    # its marker): never a developer's own server.
    if not (os.environ.get("TEST_RUN_DIR") and os.environ.get("REDIS_PORT")):
        pytest.skip("needs the private Redis of scripts/test-env.sh")
    driver = RedisCacheDriver(
        os.environ.get("REDIS_HOST", "127.0.0.1"),
        int(os.environ["REDIS_PORT"]),
        int(os.environ.get("REDIS_DB", "2")),
        None,
        prefix="versioned_cache_test",
        signing_key=_KEY,
    )
    driver.forget_pattern("*")
    yield driver
    driver.forget_pattern("*")


def test_a_lapsed_or_evicted_stamp_never_reissues_a_number_on_redis(
    redis_driver,
) -> None:
    key = "open_issues:counts:ver:9"
    before = redis_driver.stamp(key, 0, 1)
    bumped = redis_driver.stamp(key, 1, 1)
    assert bumped == before + 1
    assert 0 < redis_driver.ttl(key) <= 1

    time.sleep(1.2)  # the stamp's TTL lapses
    after_expiry = redis_driver.stamp(key, 0, 60)
    assert after_expiry > bumped

    redis_driver.forget_pattern("open_issues:*")  # operator eviction
    assert redis_driver.stamp(key, 0, 60) > after_expiry
    # A plain counter beside it keeps INCRBY's restart at 0.
    assert redis_driver.increment("rate:user:7", 1, 60) == 1
