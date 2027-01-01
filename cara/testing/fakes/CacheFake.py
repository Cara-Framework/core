"""In-memory fake for the ``Cache`` facade.

Real cache backends (Redis/Memcached) are slow and stateful between
tests. This fake is a plain ``dict`` with optional TTL semantics — the
TTL isn't time-driven (tests shouldn't rely on wall clock); it's
purely tracked so ``forever``/``put(ttl=...)`` round-trip correctly.
``throttle`` is the one call that reads the clock, because a rate-limit
bucket IS a function of time.

Counters (``increment`` / ``decrement`` / ``throttle``) live in their own
namespace, as they do on Redis and on the file driver: ``get(key)`` after
``increment(key)`` answers the default, a ``put`` never feeds a counter, and
``has`` / ``ttl`` / ``forget`` / ``forget_pattern`` / ``flush`` cover both
namespaces exactly as the real drivers do. A fake that kept both in one dict
let a test pass that read a counter with ``get`` — a read that misses in
production.
"""

from __future__ import annotations

import fnmatch
import math
import time
from collections.abc import Callable, Iterable
from typing import Any

from cara.cache import CacheLock
from cara.exceptions import CacheConfigurationException


class CacheFake:
    def __init__(self) -> None:
        self._store: dict[str, Any] = {}
        self._ttls: dict[str, int | None] = {}
        # The counter namespace (Redis keeps counters under their own prefix).
        self._counters: dict[str, int] = {}
        self._counter_ttls: dict[str, int | None] = {}
        # The highest value each version stamp ever held. Survives ``forget``,
        # ``forget_pattern`` and ``flush`` on purpose: a stamp must never come
        # back to a number it held (see ``stamp``).
        self._stamp_floors: dict[str, int] = {}

    # Production-side surface
    def get(self, key: str, default: Any = None, *, strict: bool = True) -> Any:
        return self._store.get(key, default)

    def many(
        self,
        keys: Iterable[str],
        default: Any = None,
        driver_name: str | None = None,
        *,
        strict: bool = True,
    ) -> dict[str, Any]:
        """``Cache.many``: ``{key: value}`` in the order given, ``default``
        standing in for each absent key.

        Reads through :meth:`get` so the batched and the single read cannot
        drift apart. Without it a token check that batches its revocation
        keys fell through to the real cache under this fake.
        """
        del driver_name
        return {key: self.get(key, default, strict=strict) for key in keys}

    def put(
        self,
        key: str,
        value: Any,
        ttl: int | None = None,
        *,
        strict: bool = True,
    ) -> None:
        # Contract returns None — Redis/File drivers all return None on
        # put. The fake used to return ``True`` so any test asserting
        # on the return value silently passed against the fake and
        # diverged from production.
        self._store[key] = value
        self._ttls[key] = ttl

    # No ``set`` / ``delete``: the ``Cache`` facade has never had either
    # spelling (it is ``put`` / ``forget``). The fake used to answer both, so
    # ``Cache.set(...)`` in production code passed its test and raised
    # ``AttributeError`` on the first real call — the ``Mail.raw`` outage in
    # another facade (see ``MailFake``).

    def forever(self, key: str, value: Any) -> None:
        self.put(key, value, None)

    def add(self, key: str, value: Any, ttl: int | None = None) -> bool:
        """Put-if-absent. Returns True iff key was newly added.

        Mirrors the real Redis/File driver semantics so atomic-claim
        flows (e.g. cooldown locks) round-trip correctly under tests.
        """
        if key in self._store:
            return False
        self._store[key] = value
        self._ttls[key] = ttl
        return True

    def has(self, key: str) -> bool:
        # Redis ``EXISTS`` over the value AND the counter key.
        return key in self._store or key in self._counters

    def ttl(self, key: str) -> int | None:
        """Mirror of the production ``Cache.ttl`` surface.

        Returns the TTL last associated with ``key`` via ``put`` /
        ``increment``, or ``None`` when the key is missing or has no
        expiry. The real Redis driver returns remaining seconds; the
        fake does not advance wall-clock TTL between writes, so
        callers that compare against the most-recent write get the
        same answer in both surfaces.
        """
        # The counter's expiry when a counter exists, else the value's — the
        # order ``RedisCacheDriver.ttl`` reads them in.
        if key in self._counters:
            return self._counter_ttls.get(key)
        if key not in self._store:
            return None
        return self._ttls.get(key)

    def forget(self, key: str) -> bool:
        # Redis ``forget`` deletes the value AND the counter under ``key``.
        existed = key in self._store or key in self._counters
        self._store.pop(key, None)
        self._ttls.pop(key, None)
        self._counters.pop(key, None)
        self._counter_ttls.pop(key, None)
        return existed

    def pull(self, key: str, default: Any = None) -> Any:
        """Return and remove a value in one fake-cache operation."""
        if key not in self._store:
            return default
        value = self._store.pop(key)
        self._ttls.pop(key, None)
        return value

    def forget_if(self, key: str, expected_value: Any) -> bool:
        """Atomically delete ``key`` only if it currently equals ``expected_value``.

        Required by the ``Cache`` contract — the primitive
        ``CacheLock.release`` uses to avoid the "A's TTL expires, B
        acquires, A.release deletes B's key" race. The fake used to
        omit this entirely; tests fell back to a non-atomic
        get→forget that hid the race entirely.
        """
        if key in self._store and self._store[key] == expected_value:
            self._store.pop(key, None)
            self._ttls.pop(key, None)
            return True
        return False

    def lock(self, key: str, timeout: int = 86400, owner: str | None = None) -> CacheLock:
        """``Cache.lock``: the real lock over this fake's own ``add`` and
        ``forget_if``, so a guarded section is guarded in a test too."""
        return CacheLock(self, key, timeout, owner)

    def exact_lock(
        self, key: str, timeout: int = 86400, owner: str | None = None
    ) -> CacheLock:
        """``Cache.exact_lock``: the same lock on a key taken as it stands."""
        return CacheLock(self, key, timeout, owner, exact_key=True)

    def touch_if(self, key: str, expected_value: Any, ttl: int) -> bool:
        """Reset ``key``'s TTL only if it currently equals ``expected_value``.

        The heartbeat-lease renewal twin of :meth:`forget_if`: never creates
        the key, never touches another owner's value.
        """
        if isinstance(ttl, bool) or not isinstance(ttl, int) or ttl <= 0:
            raise CacheConfigurationException(
                "touch_if requires a positive integer ttl in seconds"
            )
        if key in self._store and self._store[key] == expected_value:
            self._ttls[key] = ttl
            return True
        return False

    def raw_key(self, key: str, driver_name: str | None = None) -> str:
        """``Cache.raw_key``: the fake has no raw connection, hence no
        physical namespace: ``key`` unchanged."""
        return key

    def flush(self) -> None:
        self._store.clear()
        self._ttls.clear()
        self._counters.clear()
        self._counter_ttls.clear()

    def remember(
        self,
        key: str,
        ttl: int | None,
        callback: Callable[[], Any],
        *,
        strict: bool = True,
    ) -> Any:
        # ``callback`` is the facade's own parameter name: as ``factory`` the
        # fake accepted ``remember(..., factory=fn)``, which the real
        # ``Cache.remember`` rejects.
        del strict
        if key in self._store:
            return self._store[key]
        value = callback()
        self.put(key, value, ttl)
        return value

    def remember_with_negative(
        self,
        key: str,
        hit_ttl: int,
        miss_ttl: int,
        callback: Callable[[], Any],
        driver_name: str | None = None,
        *,
        sentinel: Any = "",
        strict: bool = True,
    ) -> Any | None:
        """``remember`` that also caches the MISS, as the real facade does.

        A fake missing a method the facade has is not a smaller fake — it is a
        test that cannot run. Any suite reaching for this one fell back to the
        live Redis, which meant it needed a server on 127.0.0.1 and silently
        no-opped under ``pytest --disable-socket``.

        Mirrors ``Cache.remember_with_negative``: a stored sentinel reads back
        as ``None``, a ``None`` result stores the sentinel under ``miss_ttl``,
        and anything else stores under ``hit_ttl``.
        """
        del driver_name, strict
        missing = object()
        cached = self._store.get(key, missing)
        if cached is not missing:
            return None if cached == sentinel else cached
        result = callback()
        if result is not None:
            self.put(key, result, hit_ttl)
        else:
            self.put(key, sentinel, miss_ttl)
        return result

    def increment(self, key: str, amount: int = 1, ttl: int | None = None) -> int:
        """Atomically increment ``key`` by ``amount``.

        Signature now matches the Cache contract — callers passing
        ``ttl=`` (e.g. version-stamp helpers in BrandCache /
        CategoryCache / BrowsingHistoryService) previously
        crashed against the fake with TypeError. ``ttl``
        applies on first creation only; subsequent increments do not
        refresh the TTL, mirroring Redis ``INCRBY`` semantics.
        """
        if isinstance(amount, bool) or not isinstance(amount, int):
            raise TypeError("Cache counter amount must be an integer")
        if isinstance(ttl, bool) or not isinstance(ttl, int) or ttl <= 0:
            raise ValueError("Cache counters require a positive integer expiration")
        existed = key in self._counters
        current = self._counters.get(key, 0)
        if isinstance(current, bool) or not isinstance(current, int):
            raise ValueError(f"Cache counter '{key}' contains a non-integer value")
        value = current + amount
        self._counters[key] = value
        if not existed:
            self._counter_ttls[key] = ttl
        return value

    def decrement(self, key: str, amount: int = 1, ttl: int | None = None) -> int:
        return self.increment(key, -amount, ttl)

    def stamp(self, key: str, amount: int, ttl: int) -> int:
        """``Cache.stamp``: a version stamp that never comes back to a number
        it held.

        The real drivers seed a missing stamp from the clock; the fake, which
        reads no clock, seeds it one above the highest value the key ever held
        (0 for a key it never saw), so tests keep small, deterministic stamps
        and still see a forgotten stamp move forward instead of rewinding.
        """
        if isinstance(amount, bool) or not isinstance(amount, int):
            raise TypeError("Cache counter amount must be an integer")
        floor = self._stamp_floors.get(key)
        seed = floor + 1 if key not in self._counters and floor is not None else 0
        value = self.increment(key, seed + amount, ttl)
        self._stamp_floors[key] = value if floor is None else max(floor, value)
        return value

    def throttle(
        self,
        key: str,
        *,
        emission_interval_ms: int,
        burst: int,
        cost: int = 1,
        driver_name: str | None = None,
    ) -> tuple[bool, int, int, int]:
        """The GCRA cell exactly as the Redis and file drivers evaluate it.

        Without it every rate-limited path under this fake fell through to a
        real cache. ``tests/cache/test_cache_throttle_gcra.py`` runs the same
        frozen-clock scenarios against this and the file driver, so the two
        cannot drift apart.
        """
        del driver_name
        for name, value in (
            ("emission_interval_ms", emission_interval_ms),
            ("burst", burst),
            ("cost", cost),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise CacheConfigurationException(
                    f"Cache throttle {name} must be a positive integer"
                )
        # The GCRA cell is a counter-namespace integer on Redis.
        stored = self._counters.get(key)
        if stored is not None and (
            isinstance(stored, bool) or not isinstance(stored, int)
        ):
            raise CacheConfigurationException(
                f"Cache throttle cell '{key}' contains a non-integer value"
            )
        now = int(time.time() * 1000)
        tolerance = emission_interval_ms * burst
        tat = now if stored is None or stored < now else stored
        next_tat = tat + emission_interval_ms * cost
        allow_at = next_tat - tolerance
        if now < allow_at:
            remaining = max(0, (tolerance - (tat - now)) // emission_interval_ms)
            return False, remaining, allow_at - now, tat - now
        full_after = next_tat - now
        self._counters[key] = next_tat
        self._counter_ttls[key] = math.ceil(full_after / 1000)
        remaining = max(0, (tolerance - full_after) // emission_interval_ms)
        return True, remaining, 0, full_after

    def forget_pattern(self, pattern: str) -> int:
        """Delete every key matching ``pattern`` (glob-style ``*`` only).

        Mirrors the real driver's contract closely enough for prod
        callers (``HomeCacheInvalidator``, admin cache controller) to
        round-trip under tests. Only ``*`` wildcards are honoured —
        ``?`` / character classes are not used in callers and aren't
        worth modelling here.
        """

        # Both namespaces, each key counted once per namespace — Redis
        # deletes (and counts) the value key and the counter key separately.
        values = [k for k in self._store if fnmatch.fnmatchcase(k, pattern)]
        counters = [k for k in self._counters if fnmatch.fnmatchcase(k, pattern)]
        for k in values:
            self._store.pop(k, None)
            self._ttls.pop(k, None)
        for k in counters:
            self._counters.pop(k, None)
            self._counter_ttls.pop(k, None)
        return len(values) + len(counters)

    def forget_by_prefix(self, prefix: str) -> int:
        """Delete every key starting with ``prefix``.

        Convenience wrapper over :meth:`forget_pattern` — matches the
        real ``Cache.forget_by_prefix`` so prefix-sweep callers
        (``Cache.forget_by_prefix("reports:daily:")``) behave the
        same in production and in tests.
        """
        return self.forget_pattern(f"{prefix}*")

    # ── Test-time helpers ────────────────────────────────────────────
    # Inspection spans both namespaces (a value shadows a counter of the same
    # key): a test asserting on a counter it incremented keeps working.

    def all(self) -> dict[str, Any]:
        return {**self._counters, **self._store}

    def ttl_of(self, key: str) -> int | None:
        if key in self._store:
            return self._ttls.get(key)
        return self._counter_ttls.get(key)

    def assert_has(self, key: str, value: Any = ...) -> None:
        stored = self.all()
        if key not in stored:
            raise AssertionError(f"Expected cache key {key!r}, not found")
        if value is not ... and stored[key] != value:
            raise AssertionError(
                f"Cache key {key!r} = {stored[key]!r}, expected {value!r}"
            )

    def assert_missing(self, key: str) -> None:
        if key in self._store or key in self._counters:
            raise AssertionError(f"Expected cache key {key!r} to be missing")

    def clear(self) -> None:
        self.flush()
