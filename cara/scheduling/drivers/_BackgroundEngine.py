"""_BackgroundEngine — the engine ``APSchedulerDriver`` runs.

APScheduler's ``BackgroundScheduler`` plus one thing a job may ask of it from
its own executor thread: bring its next run forward (``bring_forward``).
Imported where the driver builds its engine: cara declares no apscheduler
dependency.
"""

from __future__ import annotations

import logging
import threading
from datetime import datetime

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.schedulers.base import STATE_RUNNING

_logger = logging.getLogger("cara.scheduling")


class _BackgroundEngine(BackgroundScheduler):
    """A ``BackgroundScheduler`` whose next runs a job thread can move forward.

    Every job-store read or write takes the engine's job-store lock, and
    ``shutdown(wait=True)`` holds that lock while it waits for the executor
    threads: a job thread that reads or modifies a job deadlocks a SIGTERM
    that lands between its state check and its lock. So a job thread only
    RECORDS the move and wakes the engine; the engine's own thread, which
    shutdown never waits on under that lock, applies it before its next pass.
    """

    def __init__(self, *args, **kwargs) -> None:
        self._forward_runs: dict[str, datetime] = {}
        self._forward_guard = threading.Lock()
        super().__init__(*args, **kwargs)

    def bring_forward(self, job_id: str, run_at: datetime) -> None:
        """Run ``job_id`` at ``run_at`` at the latest — never later than its
        own next run. Takes no engine lock: safe from a job's own thread."""
        with self._forward_guard:
            requested = self._forward_runs.get(job_id)
            if requested is None or run_at < requested:
                self._forward_runs[job_id] = run_at
        self.wakeup()

    def _process_jobs(self):
        if self.state == STATE_RUNNING:
            with self._forward_guard:
                moves, self._forward_runs = self._forward_runs, {}
            for job_id, run_at in moves.items():
                self._apply_forward_run(job_id, run_at)
        return super()._process_jobs()

    def _apply_forward_run(self, job_id: str, run_at: datetime) -> None:
        try:
            job = self.get_job(job_id)
            if job is None:
                return
            if job.next_run_time is not None and job.next_run_time <= run_at:
                return
            self.modify_job(job_id, next_run_time=run_at)
        except Exception:
            # The fire's stamp still says it is owed: the next boot runs it.
            _logger.warning("could not bring %s's run forward", job_id, exc_info=True)
