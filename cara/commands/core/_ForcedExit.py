"""The one door a queue worker process dies through on purpose."""

from __future__ import annotations

import os
from typing import NoReturn

from cara.facades import Log
from cara.queues import LeaseHeartbeat

#: Bound on handing back leases before a forced exit; an unreachable cache or
#: database must never hold the exit hostage (the leases then just lapse).
_RELEASE_BEFORE_EXIT_SECONDS = 5.0


def _terminate_for_redelivery(
    *, reason: str, signal_number: int | None = None
) -> NoReturn:
    """Terminate without cleanup so the broker redelivers unacked work.

    Reached only once nothing takes new work and the other runs had their
    chance: a shutdown whose consumers outlived the drain and cancellation
    budgets (a signal, or a handler past its timeout asking its worker to
    stop: ``JobProcessor._stop_after_ignored_timeout``), an operator's
    second signal, or that overrun with no worker owning the run.

    Running resource hooks or closing pika connections from here would race
    live consumers and turn the exit into ordinary job errors. ``os._exit``
    deliberately skips those callbacks; the kernel closes the process'
    sockets and open DB transactions, giving RabbitMQ/DB their native
    redelivery/rollback semantics.

    The one thing handed back first is every heartbeat lease this process
    still holds (``LeaseHeartbeat.release_all``, bounded): each delivery row,
    idempotency lease and concurrency slot goes back at once instead of
    lapsing a lease later. A released delivery row cannot be re-run early:
    its broker copy stays unacknowledged until this exit closes the
    connection. A release refunds the run's attempt unless the run had
    outlived its own timeout (``_DeliveryLease._RunBudget``): the hanging run
    stays counted toward the crash ceiling, the runs it took down do not.
    The release does not stop a run still alive here, so its idempotency
    lease is free a few seconds before the process dies; that is why only
    runs past the drain and the cancel request may reach this door.
    """
    Log.error(
        "Worker forced exit: %s; unacked jobs will redeliver",
        reason,
        category="cara.queue.delivery",
    )
    released = LeaseHeartbeat.release_all(timeout_seconds=_RELEASE_BEFORE_EXIT_SECONDS)
    if released:
        Log.warning(
            "Worker forced exit released %s lease(s) held by unfinished jobs",
            released,
            category="cara.queue.delivery",
        )
    exit_code = (
        128 + int(signal_number)
        if signal_number is not None
        else getattr(os, "EX_TEMPFAIL", 75)
    )
    os._exit(exit_code)
