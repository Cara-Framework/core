"""
Defines the core contract for caching drivers in the Cara framework.

Any cache driver (file, redis, etc.) must implement these methods. This ensures consistent behavior
(get, put, forever, forget, flush) across drivers.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from cara.exceptions import CacheConfigurationException


class CacheContract:
    """
    A simple contract for caching operations.

    Methods:
    - get(key, default=None)
    - put(key, value, ttl=None)
    - forever(key, value)
    - forget(key)
    - flush()
    - has(key)
    - add(key, value, ttl=None)
    """

    def get(self, key: str, default: Any = None, *, strict: bool = True) -> Any:
        """Read ``key``.

        Backend and integrity failures raise by default. Callers using cache
        solely as a disposable acceleration layer must opt into
        ``strict=False`` explicitly; authority state must never confuse an
        outage with a cache miss.
        """
        raise NotImplementedError

    def many(
        self, keys: Iterable[str], default: Any = None, *, strict: bool = True
    ) -> dict[str, Any]:
        """Read several keys at once: ``{key: value}`` in the order given,
        with ``default`` for each key that is absent.

        The failure contract is :meth:`get`'s, key for key — ``strict=True``
        raises on a backend or integrity failure, never answering a default
        for a key it could not read. A driver that can fetch the keys in one
        backend round trip overrides this; the default reads them in turn.
        """
        return {key: self.get(key, default, strict=strict) for key in keys}

    def put(
        self,
        key: str,
        value: Any,
        ttl: int | None = None,
        *,
        strict: bool = True,
    ) -> None:
        raise NotImplementedError

    @staticmethod
    def _resolve_ttl(ttl: int | None, default_ttl: int) -> int:
        """Return an exact cache TTL, rejecting coercive input.

        Zero deliberately means no expiry. Negative, boolean, float and text
        values are configuration errors rather than alternate spellings.
        """
        value = default_ttl if ttl is None else ttl
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise CacheConfigurationException(
                "Cache TTL must be a non-negative integer number of seconds"
            )
        return value

    def forever(self, key: str, value: Any) -> None:
        raise NotImplementedError

    def forget(self, key: str) -> bool:
        raise NotImplementedError

    def pull(self, key: str, default: Any = None) -> Any:
        """Atomically return and delete ``key``.

        Security-sensitive one-time handles (OAuth state, login challenges,
        passwordless links) must not use a racy ``get`` followed by ``forget``.
        """
        raise NotImplementedError

    def flush(self) -> None:
        raise NotImplementedError

    def has(self, key: str) -> bool:
        """Check if a key exists in cache."""
        raise NotImplementedError

    def add(
        self,
        key: str,
        value: Any,
        ttl: int | None = None,
    ) -> bool:
        """Add a value only if key doesn't exist. Returns True if added."""
        raise NotImplementedError

    def forget_pattern(self, pattern: str) -> int:
        """
        Delete multiple keys matching a pattern.

        For Redis: Uses SCAN + DEL with glob pattern matching.
        For File: Uses glob matching on cache files.

        Args:
            pattern: Glob-style pattern (e.g., "home:*", "products:featured:*")

        Returns:
            Number of keys deleted
        """
        raise NotImplementedError

    def increment(self, key: str, amount: int = 1, ttl: int | None = None) -> int:
        """Atomically increment a key by ``amount``. Returns the new value.

        If the key does not exist it is initialised to 0 before incrementing.
        Callers must provide a positive ``ttl``; permanent authority counters
        are forbidden. Subsequent increments preserve the original window.
        Every driver guarantees atomicity across its supported concurrency
        boundary (Redis server-side, file cache through a process file lock).
        """
        raise NotImplementedError

    def stamp(self, key: str, amount: int, ttl: int) -> int:
        """Advance the version stamp at ``key`` by ``amount`` (0 reads it).

        A stamp names cache entries (``...:v{stamp}:...``), so it must never
        come back to a number it has held: an entry written under that number
        may still be alive and would be served as current. A missing stamp is
        therefore first seeded ABOVE every value it held before (the backend's
        clock in microseconds), never at 0, and then advanced, in one atomic
        step. Expiry and eviction can drop a stamp; neither can rewind it.
        ``ttl`` applies on creation, as for :meth:`increment`. The stamp lives
        in the counter namespace.
        """
        raise NotImplementedError

    def ttl(self, key: str) -> int | None:
        """Return the key's remaining expiry, or ``None`` when absent."""
        raise NotImplementedError

    def throttle(
        self,
        key: str,
        *,
        emission_interval_ms: int,
        burst: int,
        cost: int = 1,
    ) -> tuple[bool, int, int, int]:
        """Spend ``cost`` cells from the GCRA bucket at ``key``, atomically.

        Returns ``(allowed, remaining, retry_after_ms, reset_after_ms)``: whether
        the spend happened, how many more cells the bucket holds, how long until
        a refused spend would fit, and how long until the bucket is full. The
        stored state is the bucket's theoretical arrival time — the moment it
        would be full again at its steady pace — and it expires at that moment,
        so an idle key costs nothing.

        A refused spend writes nothing. Every driver MUST make the
        read-decide-write one atomic step against ONE clock for all callers:
        Redis evaluates it server-side on the server's clock, the file cache
        serializes it under the process file lock.
        """
        raise NotImplementedError

    def forget_if(self, key: str, expected_value: Any) -> bool:
        """
        Atomically delete ``key`` only if its current value equals
        ``expected_value``. Returns True iff the delete actually happened.

        This is the primitive used by ``CacheLock.release`` to avoid the
        classic "lock A's TTL expires, lock B acquires, lock A's release
        deletes B's key" race. A non-atomic ``get -> forget`` cannot
        distinguish those two cases.

        Every driver MUST guarantee atomicity; a non-atomic implementation is
        not a cache-lock implementation.
        """
        raise NotImplementedError

    def touch_if(self, key: str, expected_value: Any, ttl: int) -> bool:
        """
        Atomically reset ``key``'s expiry to ``ttl`` seconds from now only if
        its current value equals ``expected_value``. Returns True iff the
        expiry was reset.

        The renewal primitive of a heartbeat lease: the owner keeps a short
        lease alive while it runs, and a lease that lapsed — or was re-taken
        by another owner — is never extended or recreated. A missing or
        expired key returns False and stays absent.

        Every driver MUST make the compare and the expiry reset one atomic
        step, exactly like :meth:`forget_if`.
        """
        raise NotImplementedError
