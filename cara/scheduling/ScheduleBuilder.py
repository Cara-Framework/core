"""
Schedule Builder for the Cara framework.

This module provides utilities for building and configuring job schedules in a fluent interface.
Supports Laravel-style schedule features including overlapping prevention and maintenance mode.
"""

from __future__ import annotations

from collections.abc import Callable


class ScheduleBuilder:
    def __init__(self, driver, identifier, callback, options):
        self.driver = driver
        self.identifier = identifier
        self.callback = callback
        self.options = options or {}
        # Schedule configuration
        self._without_overlapping = False
        self._skip_if_maintenance = False
        self._timezone = None

    def _resolve_timezone(self, explicit):
        """Pick the timezone the trigger spec should carry.

        Explicit per-trigger kwarg wins over the fluent ``.timezone()``
        setter — keeps existing callers (e.g. ``ScheduleWorkCommand``
        which passes ``timezone=`` as a kwarg) working unchanged while
        letting a fluent chain set a per-builder default. Without this
        fallback, ``.timezone('Europe/London').daily()`` shipped to
        the driver with NO timezone and APScheduler defaulted to the
        worker's local TZ — a "daily at 09:00 London" job actually
        ran at 09:00 UTC, an hour off during BST.
        """
        return explicit if explicit else self._timezone

    def cron(self, expression, timezone=None):
        spec = {"type": "cron", "expression": expression}
        resolved_tz = self._resolve_timezone(timezone)
        if resolved_tz:
            spec["timezone"] = resolved_tz
        self.driver.schedule_job(
            self.identifier,
            self.callback,
            spec,
            self.options,
        )
        return self

    def daily(self, hour=0, minute=0, timezone=None):
        spec = {
            "type": "daily",
            "hour": hour,
            "minute": minute,
        }
        resolved_tz = self._resolve_timezone(timezone)
        if resolved_tz:
            spec["timezone"] = resolved_tz
        self.driver.schedule_job(
            self.identifier,
            self.callback,
            spec,
            self.options,
        )
        return self

    def hourly(self, minute=0, timezone=None):
        spec = {"type": "hourly", "minute": minute}
        resolved_tz = self._resolve_timezone(timezone)
        if resolved_tz:
            spec["timezone"] = resolved_tz
        self.driver.schedule_job(
            self.identifier,
            self.callback,
            spec,
            self.options,
        )
        return self

    def interval(self, seconds=0, minutes=0, hours=0, days=0, weeks=0):
        # Days and weeks ride through too: the driver refuses a period that
        # adds up to zero, which is what a days-only interval became when
        # these two were not forwarded.
        spec = {
            "type": "interval",
            "seconds": seconds,
            "minutes": minutes,
            "hours": hours,
            "days": days,
            "weeks": weeks,
        }
        self.driver.schedule_job(
            self.identifier,
            self.callback,
            spec,
            self.options,
        )
        return self

    def at(self, when):
        spec = {"type": "at", "run_date": when}
        self.driver.schedule_job(
            self.identifier,
            self.callback,
            spec,
            self.options,
        )
        return self

    def weekly(self, day_of_week, hour=0, minute=0, timezone=None):
        spec = {
            "type": "weekly",
            "day_of_week": day_of_week,
            "hour": hour,
            "minute": minute,
        }
        resolved_tz = self._resolve_timezone(timezone)
        if resolved_tz:
            spec["timezone"] = resolved_tz
        self.driver.schedule_job(
            self.identifier,
            self.callback,
            spec,
            self.options,
        )
        return self

    def snapshot_meta(self, meta: dict) -> ScheduleBuilder:
        """
        Attach opaque, JSON-serializable metadata to this entry's published
        snapshot row.

        The published snapshot (``cara.scheduling.Snapshot``) is the only
        thing a reader process can see about the live schedule, and it
        carries ``{id, name, next_run_at}``. When an application knows
        something about an entry that a reader needs — the interval
        vocabulary behind a sweep, a display grouping — that fact otherwise
        has to travel on a SECOND cache key the application invents,
        publishes and reads itself, duplicating a constant across two
        deployables. This is the passthrough that removes the need for that
        second channel.

        Cara never interprets the contents: it stores the dict against the
        job id and copies it into the snapshot entry as ``meta``. Keep it
        small and JSON-serializable — it is republished on every snapshot
        tick.

        Must be called BEFORE the terminal ``.interval()`` / ``.daily()`` /
        ``.cron()`` call, same rule as ``without_overlapping`` — those
        methods dispatch ``options`` to the driver immediately.

        Example:
            scheduler.command("sweep:inbox").snapshot_meta(
                {"default_minutes": 360}
            ).interval(minutes=15)

        Returns:
            self for fluent interface
        """
        self.options["snapshot_meta"] = dict(meta or {})
        return self

    # 86400 s = the documented 24 hours. This default was 1440 — the Laravel
    # number, which is MINUTES there — so the fluent lock lapsed after 24
    # minutes and a longer run lost its overlap protection, while the dict
    # config path and the driver's own fallback already used 86400.
    def without_overlapping(self, timeout: int = 86400) -> ScheduleBuilder:
        """
        Prevent this scheduled task from overlapping executions (Laravel-style).

        Uses a distributed cache lock (keyed on the scheduled identifier) so
        only one instance runs at a time across every process that boots the
        scheduler. If a previous execution is still running when the trigger
        fires, the current execution is skipped.

        The lock is a short lease the running process renews (see
        ``drivers/_OverlapLock``): a run of any length keeps it, and a
        process that is killed mid-run frees the entry within two minutes.

        Args:
            timeout: The longest one run may hold the lock, in seconds
                (default: 24 hours). No renewal reaches past it, so the lock
                expires at it at the latest.

        Example:
            scheduler.command("send:emails").daily().without_overlapping()

        Returns:
            self for fluent interface
        """
        # Both flags MUST land in ``options`` — that dict is what the driver
        # actually sees. Stashing them only on ``self`` made this a no-op for
        # years: APScheduler ran the bare callback with no lock, so two
        # services pods firing the same cron at the same wall-clock minute
        # both executed in parallel.
        self._without_overlapping = True
        self.options["without_overlapping"] = True
        self.options["lock_timeout"] = timeout
        return self

    def catch_up(self) -> ScheduleBuilder:
        """
        Run a fire that fell due while the scheduler was down, once, on boot.

        The scheduler's job store is in memory, so a restart computes every
        next run from boot time: a daily cron whose minute fell inside a
        deploy does not run that day, and an interval re-anchors to boot (a
        24h interval on a scheduler restarted more often never runs). A
        catch-up entry remembers its last run in the cache and, on start,
        runs a missed fire immediately (coalesced to one run) or keeps its
        remembered cadence. A fire a gate refused (the overlap lock, the
        job's idempotency lease, a throttle) did not run, so it stays owed
        and is asked again once the refusal clears. Declare it only on work
        whose run is idempotent and whose lateness is better than its
        absence.

        Must be called BEFORE the terminal ``.interval()`` / ``.daily()`` /
        ``.cron()`` call — those methods dispatch ``options`` immediately.

        Example:
            scheduler.command("billing:close").catch_up().daily(hour=2)

        Returns:
            self for fluent interface
        """
        self.options["catch_up"] = True
        return self

    def executor(self, name: str) -> ScheduleBuilder:
        """
        Run this task on a named executor pool instead of the default one.

        A short probe sharing one bounded pool with long sweeps waits behind
        them — and is dropped as missed once it waits past the misfire grace
        time. The pool itself is declared in the driver settings
        (``executors``); naming one that does not exist fails at registration.

        Must be called BEFORE the terminal ``.interval()`` / ``.daily()`` /
        ``.cron()`` call — those methods dispatch ``options`` immediately.

        Example:
            scheduler.command("outbox:probe").executor("probes").interval(minutes=1)

        Returns:
            self for fluent interface
        """
        self.options["executor"] = str(name)
        return self

    def skip_if_maintenance(self) -> ScheduleBuilder:
        """
        Skip this scheduled task during maintenance mode (Laravel-style).

        Useful for preventing long-running tasks from interfering with maintenance windows.

        Example:
            scheduler.command("queue:work").everyMinute().skip_if_maintenance()

        Returns:
            self for fluent interface
        """
        self._skip_if_maintenance = True
        self.options["skip_if_maintenance"] = True
        return self

    def timezone(self, tz: str) -> ScheduleBuilder:
        """
        Set the timezone for this scheduled task (Laravel-style).

        The task will be executed at the specified time in this timezone.

        Args:
            tz: Timezone string (e.g., "America/New_York", "Europe/London")

        Example:
            scheduler.command("report:daily").daily(hour=9).timezone("America/New_York")

        Returns:
            self for fluent interface
        """
        self._timezone = tz
        self.options["timezone"] = tz
        return self

    def on_success(self, callback: Callable) -> ScheduleBuilder:
        """
        Register a callback to run if the task succeeds (Laravel-style).

        Args:
            callback: Function to call on success, receives the task result

        Example:
            scheduler.command("send:emails").daily().on_success(lambda: Log.info("Emails sent"))

        Returns:
            self for fluent interface
        """
        self.options["on_success"] = callback
        return self

    def on_failure(self, callback: Callable) -> ScheduleBuilder:
        """
        Register a callback to run if the task fails (Laravel-style).

        Args:
            callback: Function to call on failure, receives the exception

        Example:
            scheduler.command("send:emails").daily().on_failure(lambda e: Log.error(str(e)))

        Returns:
            self for fluent interface
        """
        self.options["on_failure"] = callback
        return self
