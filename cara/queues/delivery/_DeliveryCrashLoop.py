"""What a worker's death costs the rows it was running, and the crash ceiling.

WHO IS CHARGED FOR A DEATH. A worker runs several deliveries at once, and a
death it did not choose (the kernel's OOM killer, SIGKILL, a lost host) ends
all of them with nothing to say which one caused it. Charging every row meant
three such deaths dead-lettered a bystander as a crash loop, which nothing
replays. So the death of a SHARED execution is charged to nobody: each row
gets its attempt back and is marked ``crash_suspect``. A suspect whose
tracker is still open is leased only isolated (``claim_execution`` answers
``isolate`` until the worker holds its run-isolation gate), so its next death
has one possible cause. A bystander finishes its isolated run and is done;
the row that kills its worker does so alone until it reaches the ceiling,
taking no other row with it.

THE CHARGE IS DECIDED BY THE CLAIM'S RECORD, never inferred from
``crash_suspect``: the lease carries ``ran_alone``, the worker's own word
that it ran nothing beside the row (a one-slot worker always; a multi-slot
worker holding its gate exclusive). A death is charged exactly when the dead
lease's ``ran_alone`` is true. So a first death in a one-slot worker is
charged, and a suspect leased beside others (its tracker already finished,
nothing to isolate) is refunded like any shared execution. ``ran_alone`` is
true only while a lease taken alone is held: every statement that ends a
lease clears it, and the next claim records its own.

A run past its own timeout is charged without any of this
(``abandon_execution(refund_attempt=False)``): its cause is already known.
"""

from __future__ import annotations

from typing import Any

import pendulum

from cara.exceptions import QueueException
from cara.facades import Log
from cara.queues.tracking.JobTracker import JobTracker

from .DeliveryClaim import DeliveryClaim


def _delivery_return_after_worker_death(
    self,
    database: Any,
    job_id: str,
    now: pendulum.DateTime,
    *,
    ran_alone: bool,
    holds: str,
    holds_params: list[Any],
    republish: bool,
) -> bool:
    """Put one ``processing`` row whose worker died back to ``pending``.

    The one place a death the worker did not choose is accounted for, shared
    by stale-lease recovery and a broker copy reclaiming a lapsed row. Both
    hold the row locked and pass ``ran_alone``, the column the dead lease
    was claimed with: only an execution that ran alone keeps its attempt. A
    shared execution's attempt is refunded and the row becomes a suspect.
    ``ran_alone`` is cleared with the lease here as in every other statement
    that ends one; the next claim records its own.

    ``holds`` is the caller's SQL proof that the lease it read is still the
    row's (``holds_params`` bound in order); ``False`` means another holder
    took the row and nothing was written. ``republish`` returns the row to
    the publication outbox (recovery: the broker copy may be gone); a caller
    holding the broker copy keeps the row published.
    """
    outbox = (
        "publish_status = %s, publish_retry_at = %s, published_at = NULL, "
        "publish_lease_token = NULL, publish_lease_expires_at = NULL, "
        "last_publish_error = NULL, "
        if republish
        else ""
    )
    outbox_params = [self.PUBLISH_PENDING, now] if republish else []
    refund = "" if ran_alone else "attempts = GREATEST(attempts - 1, 0), "
    affected = database.statement(
        f"UPDATE {self.table} SET status = %s, {outbox}{refund}"
        "crash_suspect = TRUE, ran_alone = FALSE, lease_token = NULL, "
        f"lease_expires_at = NULL, updated_at = %s WHERE job_id = %s AND status = %s AND {holds}",
        [
            self.STATUS_PENDING,
            *outbox_params,
            now,
            job_id,
            self.STATUS_PROCESSING,
            *holds_params,
        ],
    )
    if not self._affected(affected):
        return False
    if ran_alone:
        Log.warning(
            "Queue delivery %s: its worker died while it ran alone; the "
            "execution counts toward the crash ceiling.",
            job_id,
            category="cara.queue.delivery",
        )
    else:
        Log.warning(
            "Queue delivery %s: its worker died while it ran beside other "
            "jobs; the execution is not counted and its next run is isolated.",
            job_id,
            category="cara.queue.delivery",
        )
    return True


def _delivery_account_dead_execution(
    self,
    database: Any,
    job_id: str,
    db_job_id: int,
    row: Any,
    now: pendulum.DateTime,
) -> DeliveryClaim | None:
    """Account for the dead execution a broker copy found on its row.

    ``claim_execution`` holds ``row`` locked, read its lease as lapsed and its
    tracker as open. Answers the terminal claim when the death reached the
    ceiling; otherwise the row is ``pending`` again (still published: the
    caller holds its broker copy), its tracker reset, and ``None`` lets the
    claim go on.
    """
    ran_alone = bool(self._row_value(row, "ran_alone"))
    holds = "(lease_expires_at IS NULL OR lease_expires_at <= %s)"
    if (
        ran_alone
        and int(self._row_value(row, "attempts") or 0) >= self.CRASH_RECLAIM_CEILING
    ):
        if not self._settle_crash_loop(
            database, job_id, db_job_id, now, holds=holds, holds_params=[now]
        ):
            raise QueueException("Queue delivery crash-loop settlement was lost.")
        return DeliveryClaim(
            self.STATUS_DEAD_LETTERED, terminal_reason=self.CRASH_LOOP_REASON
        )
    if not self._return_after_worker_death(
        database,
        job_id,
        now,
        ran_alone=ran_alone,
        holds=holds,
        holds_params=[now],
        republish=False,
    ):
        raise QueueException("Queue delivery dead-execution recovery was lost.")
    database.statement(
        *JobTracker.reset_statement(
            db_job_id, now, only_from=("pending", "processing", "retrying")
        )
    )
    return None


def _delivery_settle_crash_loop(
    self,
    database: Any,
    job_id: str,
    db_job_id: int,
    now: pendulum.DateTime,
    *,
    holds: str,
    holds_params: list[Any],
) -> bool:
    """Dead-letter one ``processing`` row whose executions hit the ceiling.

    The single definition of what the crash ceiling does to a row, shared by
    stale-lease recovery, a broker copy reclaiming a lapsed row, and a forced
    exit abandoning a run that outlived its timeout. Re-running the body
    would take another worker with it until the envelope expires, days away.

    ``holds`` is the caller's SQL proof that it may settle this row (with
    ``holds_params`` bound in order): a lapsed lease for recovery and
    reclaim, the caller's own lease token for an abandon. A row another
    holder has taken does not match, nothing is written, and the answer is
    ``False``; the caller decides what losing the row means for it.

    ``post_hooks_completed_at`` is left as it is (NULL on a processing row):
    ``failed()`` is still due, and the tracker is marked failed in the same
    transaction, so the hooks runner and the dashboard agree.
    """
    affected = database.statement(
        f"UPDATE {self.table} SET status = %s, completed_at = %s, "
        "terminal_reason = %s, lease_token = NULL, ran_alone = FALSE, "
        "lease_expires_at = NULL, publish_lease_token = NULL, "
        "publish_lease_expires_at = NULL, updated_at = %s "
        f"WHERE job_id = %s AND status = %s AND {holds}",
        [
            self.STATUS_DEAD_LETTERED,
            now,
            self.CRASH_LOOP_REASON,
            now,
            job_id,
            self.STATUS_PROCESSING,
            *holds_params,
        ],
    )
    if not self._affected(affected):
        return False
    self._mark_tracker_failed(database, db_job_id, now)
    Log.error(
        "Queue delivery %s dead-lettered: %s",
        job_id,
        self.CRASH_LOOP_REASON,
        category="cara.queue.delivery",
    )
    return True


def _delivery_abandon_at_crash_ceiling(
    self, database: Any, job_id: str, lease_token: str
) -> bool:
    """Settle a forced-exit abandon whose spent attempt reached the ceiling.

    An abandon that keeps its attempt (a run past its own timeout) used to
    return the row to ``pending`` whatever ``attempts`` said, and the ceiling
    was only checked when a lease LAPSED, so a hang that kept meeting worker
    stops ran again and again with ``attempts`` growing past the ceiling.
    Runs inside the abandon's transaction; ``False`` leaves the ordinary
    release to it (below the ceiling, a finished tracker, a row not held).
    """
    row = database.select_one(
        f"SELECT db_job_id, attempts FROM {self.table} "
        "WHERE job_id = %s AND status = %s AND lease_token = %s FOR UPDATE",
        [job_id, self.STATUS_PROCESSING, lease_token],
    )
    if row is None:
        return False
    db_job_id = self._row_value(row, "db_job_id")
    if (
        db_job_id is None
        or int(self._row_value(row, "attempts") or 0) < self.CRASH_RECLAIM_CEILING
        # A finished tracker means the body ended before the exit; recovery
        # and reclaim never call that a crash loop, and neither does this.
        or not self._tracker_is_open(database, int(db_job_id))
    ):
        return False
    return self._settle_crash_loop(
        database,
        job_id,
        int(db_job_id),
        pendulum.now("UTC"),
        holds="lease_token = %s",
        holds_params=[lease_token],
    )
