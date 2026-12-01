"""
Pool ticks — the side of ``APSchedulerDriver`` that says each executor pool
still starts work.

A fire on one pool proves nothing about another, so every pool has its own
``scheduler_last_tick_timestamp_seconds{executor}`` series. Each fire stamps
its pool, and ``start()`` stamps every pool a registered job runs on: a pool
that never fires after a restart goes stale on its own series, so the alert
reads the pools from the scheduler itself and names none.

A stale series means "wedged" only if the pool should have ticked. With
``pool_tick_within_seconds`` set, ``start()`` refuses a pool whose jobs leave
a longer gap in the next day: moving the one frequent job off a pool must
fail at boot, not page as an outage.
"""

from __future__ import annotations

import contextlib
import time as _time
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from typing import Any

from cara.exceptions import InvalidArgumentException
from cara.observability import MetricsBase

#: The pool a job runs on when its entry names none (the engine's own).
_DEFAULT_EXECUTOR = "default"

# The cadence check looks this far ahead: one day holds every hourly and
# daily pattern a pool's jobs repeat.
_CADENCE_HORIZON = timedelta(days=1)
_AFTER = timedelta(microseconds=1)


def _mark_pool_tick(executor: str, metrics: Any = MetricsBase) -> None:
    """Stamp ``executor``'s tick series with this instant (``metrics``: the
    caller's registry, so the driver's stays the one written)."""
    with contextlib.suppress(AttributeError, TypeError):
        metrics.scheduler_last_tick_timestamp_seconds.labels(executor=executor).set(
            _time.time()
        )


def _job_pool(job_opts: dict) -> str:
    """The pool a registered job runs on."""
    return str(job_opts.get("executor") or _DEFAULT_EXECUTOR)


def _pools_in_use(registry: Iterable[tuple[str, Any, Any, dict]]) -> set[str]:
    """Every pool a registered job runs on."""
    return {_job_pool(job_opts) for _id, _cb, _trigger, job_opts in registry}


def _fire_times(trigger: Any, start: datetime, end: datetime) -> list[datetime]:
    times: list[datetime] = []
    fire = trigger.get_next_fire_time(None, start)
    while fire is not None and fire <= end:
        times.append(fire)
        fire = trigger.get_next_fire_time(fire, fire + _AFTER)
    return times


def _widest_gap(times: list[datetime], start: datetime, end: datetime) -> float:
    edges = [start, *sorted(times), end]
    return max((b - a).total_seconds() for a, b in zip(edges, edges[1:], strict=False))


def _refuse_quiet_pools(
    registry: Iterable[tuple[str, Any, Any, dict]], within_seconds: Any
) -> None:
    """Refuse a pool whose jobs leave a gap wider than ``within_seconds``.

    No setting, no check. A pool passes on its first job that alone keeps
    the gap; otherwise on all its jobs' fires together.
    """
    if not within_seconds:
        return
    limit = float(within_seconds)
    start = datetime.now(UTC)
    end = start + _CADENCE_HORIZON
    by_pool: dict[str, list[Any]] = {}
    for _id, _cb, trigger, job_opts in registry:
        by_pool.setdefault(_job_pool(job_opts), []).append(trigger)
    for pool, triggers in sorted(by_pool.items()):
        merged: list[datetime] = []
        for trigger in triggers:
            times = _fire_times(trigger, start, end)
            if _widest_gap(times, start, end) <= limit:
                break
            merged.extend(times)
        else:
            gap = _widest_gap(merged, start, end)
            if gap > limit:
                raise InvalidArgumentException(
                    f"Scheduler pool {pool!r} would not start a job for "
                    f"{int(gap)} s; every pool must tick within {int(limit)} s "
                    f"(pool_tick_within_seconds) or its tick reads as a wedge."
                )
