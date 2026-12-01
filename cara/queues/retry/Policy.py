"""Single source of truth for the framework's default retry policy.

The production worker derives its attempt budget + backoff schedule here so
job classes and the worker never restate the defaults.

A job class still overrides per-job by declaring ``max_attempts`` and/or
``retry_backoff`` (a list of per-attempt delays in seconds) at the class
level.
"""

from __future__ import annotations

import math
from collections.abc import Sequence

# Max delivery attempts before a job is dead-lettered.
DEFAULT_MAX_ATTEMPTS = 3

# Per-attempt backoff in seconds, indexed by (attempt - 1); attempts past
# the end of the tuple reuse the last entry. 1/5/30 covers the fastest
# realistic recovery windows (DB connection drop, broker reconnect,
# gateway 5xx) without holding a poisoned message in flight long enough to
# back the queue up. Pre-policy the consumer nacked every failure straight
# to the DLX, so a single transient hiccup lost the job permanently.
DEFAULT_RETRY_BACKOFF_SECONDS = (1, 5, 30)

# Max THROTTLE re-deliveries before a job is dead-lettered. A throttle
# ("the job never got a slot") deliberately does not burn the delivery
# budget above, otherwise healthy jobs would DLQ purely from losing the
# slot lottery — but "does not count" was implemented as "never advances",
# so a throttled job re-queued itself forever at a frozen 1s backoff,
# appending two DB writes and a broker publish to the durable outbox every
# cycle with no terminal signal to operators. The throttle lane therefore
# gets its OWN finite budget, indexed by its OWN counter, and reuses
# DEFAULT_RETRY_BACKOFF_SECONDS so a saturated key escalates 1s → 5s → 30s
# instead of hot-spinning. 50 attempts ≈ 25 minutes at the 30s ceiling:
# generous enough that a transient capacity dip never dead-letters, finite
# enough that sustained starvation reaches the DLQ where it is visible.
# A job overrides per-job with a class-level ``max_throttle_attempts``; one
# that declares none and runs longer than this spans gets
# ``default_max_throttle_attempts``.
DEFAULT_MAX_THROTTLE_ATTEMPTS = 50

# Fractional ± jitter applied to each retry delay. Without it, N workers
# that all failed on the same downstream blip would retry on the same
# second and recreate the spike that caused the failure; 25% spread smears
# the recovery wave while staying inside the schedule's intent.
DEFAULT_RETRY_JITTER_FRACTION = 0.25

# What a throttled delivery waits on is usually a HOLDER: the run that owns
# its idempotency lease or its concurrency slot, often a run of its own
# class. Waiting one such run out is not starvation, so a job that declares
# no budget gets one that outlasts a full run of itself plus this grace:
# the worker's stop for an overrun (timeout + 5 s, then its drain) and the
# one heartbeat lease (120 s) a killed holder's claim outlives it by.
THROTTLE_HOLDER_GRACE_SECONDS = 150


def default_max_throttle_attempts(
    timeout_seconds: float,
    backoff: Sequence[float] = DEFAULT_RETRY_BACKOFF_SECONDS,
    jitter_fraction: float | None = None,
) -> int:
    """The throttle budget of a job that declares no ``max_throttle_attempts``.

    ``DEFAULT_MAX_THROTTLE_ATTEMPTS``, or as many redeliveries as span one
    full run (``timeout_seconds`` plus the holder grace) at the schedule's
    ceiling, each as early as jitter can make it. With the flat default a
    duplicate behind an hour-long run of its own key dead-lettered as
    starved 25 minutes into a wait that could not have been shorter.
    """
    try:
        ceiling = float(backoff[-1])
        fraction = (
            DEFAULT_RETRY_JITTER_FRACTION
            if jitter_fraction is None
            else float(jitter_fraction)
        )
        run_seconds = float(timeout_seconds)
    except IndexError, TypeError, ValueError:
        return DEFAULT_MAX_THROTTLE_ATTEMPTS
    # The driver clamps the spread to 0.9 and floors a delay at 1 s.
    spacing = max(1.0, ceiling * (1.0 - min(max(fraction, 0.0), 0.9)))
    outlast = math.ceil(
        (max(run_seconds, 0.0) + THROTTLE_HOLDER_GRACE_SECONDS) / spacing
    )
    # + the schedule's shorter first entries, + the delivery that then runs.
    return max(DEFAULT_MAX_THROTTLE_ATTEMPTS, len(backoff) + outlast + 1)


__all__ = [
    "DEFAULT_MAX_ATTEMPTS",
    "DEFAULT_MAX_THROTTLE_ATTEMPTS",
    "DEFAULT_RETRY_BACKOFF_SECONDS",
    "DEFAULT_RETRY_JITTER_FRACTION",
    "THROTTLE_HOLDER_GRACE_SECONDS",
    "default_max_throttle_attempts",
]
