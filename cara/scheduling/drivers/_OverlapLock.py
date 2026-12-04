"""
The overlap lock: one run of a scheduled entry at a time, across processes.

The engine's own ``max_instances=1`` only guards same-process re-entry; a
second pod (or a second process that booted the scheduler) has fresh memory
and fires the same entry at the same wall-clock minute. ``Cache.add`` is
atomic (Redis ``SET NX``), so it is the distributed mutex.

THE LOCK IS A HEARTBEAT LEASE, NOT A TTL SIZED TO THE WORST CASE. It is taken
for ``OVERLAP_LEASE_SECONDS`` and renewed by the process that runs the body
(:class:`cara.queues.LeaseHeartbeat`, the machinery every queue lease uses),
so a run of any length keeps it and a killed holder's lock lapses within one
lease. It used to be taken once for ``lock_timeout`` (a day by default): a
body that outran it lost its protection mid-run, and a holder that was killed
(OOM, a restart) kept every later fire refused for the rest of that day.

``lock_timeout`` is now the CEILING of one run's hold, exactly: every
renewal is granted only what is left of it (``min(lease, held_until - now)``,
``held_until`` read before the lock is taken), so the key's expiry never
passes ``lock_timeout`` after the fire took it, and once nothing is left the
heartbeat stops. A wedged body cannot keep its entry dark for ever: at the
ceiling the lock lapses and the next fire runs beside the wedged one, as it
always did at the TTL.

OWNER-FENCED: each fire takes the lock with a unique ``{pid}:{uuid}`` token,
renews with ``touch_if`` (compare-and-touch) and releases with ``forget_if``
(compare-and-delete), so a run whose lock lapsed and was re-taken by a peer
never extends or deletes the peer's lock.

A release that fails (a cache blip) is retried briefly, logged, and its token
REMEMBERED: the next fire in this process first releases that token again,
still compare-and-delete. The heartbeat has stopped by then, so even a
release that never lands costs one lease, not the whole ``lock_timeout``.
"""

from __future__ import annotations

import os
import threading
import time as _time
import uuid as _uuid
from collections.abc import Callable

from cara.facades import Cache as _Cache
from cara.facades import Log
from cara.queues import JobThrottledException, LeaseHeartbeat

#: The lease the lock is taken and renewed for: how long a killed holder
#: keeps its entry refused. The same length as a job's idempotency lease
#: (``MakesIdempotentBase.JOB_LOCK_LEASE_SECONDS``); renewed every third of
#: it, so two renewals can miss before a live run's lock is at risk.
OVERLAP_LEASE_SECONDS = 120

# A failed release is retried this many times, a short pause apart, before
# its token is left for the next fire to release: a cache blip usually
# clears within a fraction of a second.
_RELEASE_ATTEMPTS = 3
_RELEASE_RETRY_DELAY_SECONDS = 0.2


def _lock_key(identifier: str) -> str:
    return f"scheduler:lock:{identifier}"


def _hold(
    identifier: str, lock_key: str, owner: str, lease_seconds: int, held_until: float
) -> LeaseHeartbeat:
    """Renew ``owner``'s lock until the body ends or ``held_until`` passes.

    Each renewal is capped at what is left before ``held_until`` (whole
    seconds, rounded down), so the last one lands the expiry at the ceiling,
    never a full lease past it. A scheduled body is a sync call on an executor thread; nothing can
    interrupt it, so a lost lock is logged (``LeaseHeartbeat`` does) and the
    run goes on, as an overrun past the old TTL did. No ``release`` is
    registered: the scheduler has no forced-exit door, and the ``finally``
    of the wrapped fire is the one release.
    """

    def _renew() -> bool:
        remaining = int(held_until - _time.monotonic())
        if remaining < 1:
            Log.warning(
                "Scheduled job '%s' has held its overlap lock for its whole "
                "lock_timeout; the lock is no longer renewed.",
                identifier,
                category="scheduler",
            )
            return False
        return bool(_Cache.touch_if(lock_key, owner, min(lease_seconds, remaining)))

    return LeaseHeartbeat(
        f"scheduler_overlap:{identifier}",
        lease_seconds=lease_seconds,
        renew=_renew,
    ).start()


def _wrap_without_overlapping(
    identifier: str, callback: Callable, lock_timeout: int
) -> Callable:
    """Wrap ``callback`` so concurrent fires across processes are serialized.

    On contention the run is *skipped*, not queued (Laravel's
    ``withoutOverlapping``): it raises ``JobThrottledException``, the refusal
    every gate raises, so the instrumentation counts it ``skipped`` and a
    catch-up entry keeps the fire owed.
    """
    lock_key = _lock_key(identifier)
    # A ``lock_timeout`` shorter than the lease is the whole hold: taken
    # once for that long and never renewed past it.
    lease_seconds = max(1, min(OVERLAP_LEASE_SECONDS, int(lock_timeout)))
    unreleased: set[str] = set()
    unreleased_guard = threading.Lock()

    def _new_owner() -> str:
        return f"{os.getpid()}:{_uuid.uuid4().hex}"

    def _release(owner: str, attempts: int) -> bool:
        for attempt in range(attempts):
            try:
                _Cache.forget_if(lock_key, owner)
                return True
            except Exception:
                if attempt + 1 < attempts:
                    _time.sleep(_RELEASE_RETRY_DELAY_SECONDS * (attempt + 1))
                    continue
                Log.warning(
                    "Scheduled job '%s' could not release its overlap lock; "
                    "the next fire retries the release.",
                    identifier,
                    category="scheduler",
                    exc_info=True,
                )
        return False

    def _release_leftovers() -> None:
        with unreleased_guard:
            leftovers = list(unreleased)
        for owner in leftovers:
            if _release(owner, attempts=1):
                with unreleased_guard:
                    unreleased.discard(owner)

    def _sync_locked(*a, **kw):
        _release_leftovers()
        owner = _new_owner()
        # Read before the take, so no expiry the run sets can pass it.
        held_until = _time.monotonic() + max(1, int(lock_timeout))
        if not _Cache.add(lock_key, owner, lease_seconds):
            Log.info(
                "Scheduled job '%s' skipped — previous run still in flight.",
                identifier,
                category="scheduler",
            )
            raise JobThrottledException(
                f"Scheduled job '{identifier}': previous run still in flight",
                key=lock_key,
            )
        heartbeat = _hold(identifier, lock_key, owner, lease_seconds, held_until)
        try:
            return callback(*a, **kw)
        finally:
            # Stop renewing BEFORE the release: a renewal in flight then
            # lands on a deleted key and misses, never recreating it.
            heartbeat.stop()
            if not _release(owner, attempts=_RELEASE_ATTEMPTS):
                with unreleased_guard:
                    unreleased.add(owner)

    _sync_locked.__name__ = getattr(callback, "__name__", f"locked_{identifier}")
    return _sync_locked
