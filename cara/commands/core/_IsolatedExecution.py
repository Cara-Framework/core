"""The worker's door for one broker delivery: beside other runs, or alone.

A delivery the ledger names a crash suspect (its last execution ended with
its worker dead, ``claim_execution`` answers ``isolate``) is leased only to a
worker that runs nothing beside it, so a death then is its own
(``_DeliveryCrashLoop``).

A worker with ONE consumer slot is that already: it claims every delivery as
isolated and never touches the gate.

A worker with several slots processes every delivery holding the process's
``RunIsolationGate`` shared, and a suspect again holding it exclusive.

WHAT THAT COSTS, and why it is paid here. From the moment a suspect starts
waiting, this process starts no other delivery, of any tenant, until the runs
in flight have ended (each bounded by its own timeout) and the suspect's own
run has (bounded by its timeout): at worst the longest timeout in flight plus
the suspect's, per suspect; suspects that wait together run back to back
behind one drain. The alternatives were weighed and refused:

* a second process per suspect in the same container shares the container's
  memory limit, so starting it right after an OOM kill invites the next one,
  which would then be charged to a bystander;
* a dedicated always-on quarantine worker needs its own queue, and a job's
  queue is signed into its envelope and checked on delivery: every product
  would carry a second route for every job, and a process that idles until
  the rare day a worker dies.

So the wait is made visible instead: ``queue_isolation_holding`` is above 0
for as long as a suspect holds this process's intake, and
``queue_isolation_seconds`` records how long each wait and each isolated run
took. A deployment alerts on the gauge.
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import Iterator

from cara.facades import Log

from . import _JobExecution
from .ActiveJobCancellationRegistry import ActiveJobCancellationRegistry
from .DeliverySettlementError import DeliverySettlementError
from .RunIsolationGate import RunIsolationGate

try:
    from cara.observability import MetricsBase
except ImportError, RuntimeError:  # pragma: no cover
    MetricsBase = None  # type: ignore

#: What a metrics backend that is missing or broken may raise; it never
#: decides whether a delivery runs.
_METRIC_ERRORS = (ImportError, RuntimeError, AttributeError, OSError)


def _left_for_redelivery(queue_name: str | None) -> bool:
    """The worker is stopping and this delivery never started.

    Nothing was claimed, so the ledger row is untouched; the broker copy
    stays unacknowledged and returns when this slot's channel closes, as an
    interrupted run's does.
    """
    Log.info(
        "Delivery on %s not started: the worker is stopping; it will redeliver",
        queue_name or "unknown",
        category="cara.queue.delivery",
    )
    return False


@contextlib.contextmanager
def _holding_intake() -> Iterator[None]:
    """Count one suspect as holding this process's intake, from the moment it
    starts waiting until its isolated run is over."""
    if MetricsBase is not None:
        with contextlib.suppress(*_METRIC_ERRORS):
            MetricsBase.queue_isolation_holding.inc()
    try:
        yield
    finally:
        if MetricsBase is not None:
            with contextlib.suppress(*_METRIC_ERRORS):
                MetricsBase.queue_isolation_holding.dec()


def _observe_phase(queue_name: str | None, phase: str, started: float) -> None:
    if MetricsBase is None:
        return
    with contextlib.suppress(*_METRIC_ERRORS):
        MetricsBase.queue_isolation_seconds.labels(
            queue=queue_name or "unknown",
            phase=phase,
        ).observe(time.monotonic() - started)


def _process_message(
    channel,
    method_frame,
    body,
    queue_name: str | None = None,
    cancellation_registry: ActiveJobCancellationRegistry | None = None,
):
    """Process one delivery, alone when the ledger asks for it."""
    if cancellation_registry is not None and cancellation_registry.single_slot:
        # One slot: this delivery has the process to itself as it is.
        outcome = _JobExecution._process_message(
            channel,
            method_frame,
            body,
            queue_name=queue_name,
            cancellation_registry=cancellation_registry,
            isolated=True,
        )
        if outcome is _JobExecution._RUN_ALONE:
            raise DeliverySettlementError(
                "Queue delivery ledger asked an isolated run to isolate again."
            )
        return outcome

    gate = RunIsolationGate.of_process()

    def _stopping() -> bool:
        return cancellation_registry is not None and cancellation_registry.worker_stopping

    if not gate.enter_shared(_stopping):
        return _left_for_redelivery(queue_name)
    try:
        outcome = _JobExecution._process_message(
            channel,
            method_frame,
            body,
            queue_name=queue_name,
            cancellation_registry=cancellation_registry,
        )
    finally:
        gate.leave_shared()
    if outcome is not _JobExecution._RUN_ALONE:
        return outcome

    # Nothing was claimed or acknowledged above. The wait ends when the runs
    # in flight have left; no new one starts while this delivery waits.
    with _holding_intake():
        waiting_since = time.monotonic()
        entered = gate.enter_exclusive(_stopping)
        _observe_phase(queue_name, "wait", waiting_since)
        if not entered:
            return _left_for_redelivery(queue_name)
        Log.warning(
            "Crash-suspect delivery on %s runs alone after waiting %.1fs; this "
            "worker starts no other delivery until it ends",
            queue_name or "unknown",
            time.monotonic() - waiting_since,
            category="cara.queue.delivery",
        )
        running_since = time.monotonic()
        try:
            outcome = _JobExecution._process_message(
                channel,
                method_frame,
                body,
                queue_name=queue_name,
                cancellation_registry=cancellation_registry,
                isolated=True,
            )
        finally:
            gate.leave_exclusive()
            _observe_phase(queue_name, "run", running_since)
    if outcome is _JobExecution._RUN_ALONE:
        raise DeliverySettlementError(
            "Queue delivery ledger asked an isolated run to isolate again."
        )
    return outcome
