"""
Catch-up memory — the side of ``APSchedulerDriver`` that keeps a fire owed.

A ``catch_up`` entry's fire is owed until its body runs. The stamp of its
last run lives outside the process, so a restart runs a fire that fell
inside it (``_catch_up_run_time``); a fire a gate refused (the overlap lock,
the job's idempotency lease, a throttle, the concurrency gate) writes no
stamp and is asked again once the refusal clears (``_wrap_catch_up``), so a
lease a killed run left behind delays the fire by the lease, not a cadence.
"""

from __future__ import annotations

import contextlib
import logging
import time as _time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from cara.facades import Cache as _Cache
from cara.facades import Log
from cara.observability import MetricsBase

_logger = logging.getLogger("cara.scheduling")

# Long enough to remember the previous fire of any calendar cadence a
# schedule can express (yearly crons included); a forgotten stamp only means
# that one boot cannot catch up.
_CATCH_UP_MEMORY_SECONDS = 366 * 86400

# A refusal that does not say when its gate reopens (an overlap: the owner
# may finish in a second or its lease may lapse in two minutes) is asked
# again after this; a live owner only costs one more refusal per period.
_OWED_RETRY_SECONDS = 60

#: ``ask_again(identifier, delay_seconds)``: bring the entry's next run
#: forward to ``delay_seconds`` from now, never past its own cadence.
AskAgain = Callable[[str, float], None]


def _last_fire_key(identifier: str) -> str:
    return f"scheduler:last_fire:{identifier}"


def _set_owed(identifier: str, owed: bool) -> None:
    with contextlib.suppress(AttributeError, TypeError):
        MetricsBase.scheduled_task_fire_owed.labels(task=identifier).set(1 if owed else 0)


def _zero_owed_series(identifier: str) -> None:
    """Export the entry's owed gauge at 0 from registration, so its rule
    reads a series that exists before the first refusal."""
    _set_owed(identifier, False)


def _refused(exc: BaseException) -> bool:
    # ``is_throttle`` is the one signal every gate refusal carries (the
    # worker reads it too); a throttle raised once the body had started
    # (a lost idempotency lease) says ``body_ran``: that fire ran.
    return bool(getattr(exc, "is_throttle", False)) and not getattr(
        exc, "body_ran", False
    )


def _retry_delay(refusal: BaseException) -> float:
    retry_after = getattr(refusal, "retry_after", None)
    if (
        isinstance(retry_after, (int, float))
        and not isinstance(retry_after, bool)
        and retry_after > 0
    ):
        return float(retry_after)
    return float(_OWED_RETRY_SECONDS)


def _wrap_catch_up(identifier: str, callback: Callable, ask_again: AskAgain) -> Callable:
    """Remember when ``callback``'s body last ran, outside this process.

    The job store lives in memory, so a restart computes every next run from
    boot time: a cron fire that fell inside the restart is never run, and an
    interval re-anchors to boot. The stamp is the fire's START time, written
    once the body returns or raises — a process killed mid-run leaves the
    previous stamp, so the next boot runs the interrupted fire again.

    A refused fire never ran, so it writes no stamp: it is still owed. It is
    asked again (``ask_again``) when the refusal says its gate reopens, or
    after ``_OWED_RETRY_SECONDS``, and ``scheduled_task_fire_owed`` stays 1
    until a fire runs. The refusal is re-raised for the instrumentation to
    count as ``skipped``. Catch-up is opt-in because it re-runs work late;
    entries whose run is idempotent and whose lateness beats absence declare
    it.
    """

    def _record(fired_at: float) -> None:
        _set_owed(identifier, False)
        try:
            _Cache.put(_last_fire_key(identifier), fired_at, _CATCH_UP_MEMORY_SECONDS)
        except Exception:
            _logger.warning("catch-up stamp failed for %s", identifier, exc_info=True)

    def _owe(refusal: BaseException) -> None:
        delay = _retry_delay(refusal)
        _set_owed(identifier, True)
        Log.info(
            "Scheduled job '%s' was refused before it ran; asking again in %ss.",
            identifier,
            int(delay),
            category="scheduler",
        )
        ask_again(identifier, delay)

    def _sync_remembered(*a, **kw):
        fired_at = _time.time()
        try:
            result = callback(*a, **kw)
        except Exception as exc:
            if _refused(exc):
                _owe(exc)
            else:
                _record(fired_at)
            raise
        _record(fired_at)
        return result

    _sync_remembered.__name__ = getattr(callback, "__name__", f"remembered_{identifier}")
    return _sync_remembered


def _catch_up_run_time(identifier: str, trigger: Any) -> datetime | None:
    """The first run a restart must honour, from the remembered last run.

    ``None`` when nothing is remembered (the engine's own next run stands).
    A fire that fell due while the scheduler was down, or was refused and not
    yet run, runs NOW; otherwise the remembered cadence is kept, so an
    interval does not re-anchor to boot and a scheduler restarted more often
    than its interval still runs.
    """
    try:
        stamp = _Cache.get(_last_fire_key(identifier))
    except Exception:
        _logger.warning("catch-up stamp unreadable for %s", identifier, exc_info=True)
        return None
    if stamp is None:
        return None
    try:
        last_fire = datetime.fromtimestamp(float(stamp), tz=UTC)
    except TypeError, ValueError, OverflowError:
        return None
    now = datetime.now(UTC)
    due = trigger.get_next_fire_time(last_fire, now)
    if due is None:
        return None
    if due <= now:
        Log.warning(
            "Scheduled job '%s' owes its %s run (the scheduler was down or the "
            "fire was refused); running it now.",
            identifier,
            due.isoformat(),
            category="scheduler",
        )
        return now
    return due
