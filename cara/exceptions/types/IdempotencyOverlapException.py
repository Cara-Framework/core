"""IdempotencyOverlapException."""

from __future__ import annotations

from .QueueException import QueueException


class IdempotencyOverlapException(QueueException):
    """Another run owns this job's idempotency lease; this dispatch did not run.

    The gate's one answer to an overlap. A queue throttle, not an execution
    failure: the worker redelivers the job after the owner without spending
    its failure budget and never settles it as done. A scheduled tick is
    skipped: a catch-up entry is asked again shortly, any other at its next
    fire; an inline run raises at its caller. Deliberately not a ``JobThrottledException``, which ``Bus``
    settles as a quiet skip.
    """

    is_throttle = True
