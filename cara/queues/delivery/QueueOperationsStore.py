"""Read/delete access to the job tracker and the delivery ledger, for operators.

Two tables, one place. The ``job`` tracker table records what the worker *did*;
the ``queue_job_delivery`` ledger records what was *published* and is the only
thing the relay ever reads. Operator commands need both, and conflating them is
the single most expensive mistake in this area — a "dead letter queue" count
taken from failed tracker rows describes jobs that may never have been
dead-lettered at all, and a retry that rewrites a tracker row republishes
nothing, because publication happens exclusively from the ledger outbox.

The ledger's own due/claim predicates are NOT here: those belong to
:class:`~cara.queues.delivery.QueueJobDeliveryStore.QueueJobDeliveryStore`,
which the relay and the hooks runner claim by. This store is the read-and-purge
surface an operator drives from a terminal.

Two ``ON DELETE RESTRICT`` foreign keys shape the delete methods:
``queue_job_delivery.db_job_id -> job.id`` and
``queue_job_delivery.replay_of -> queue_job_delivery.job_id``. A tracker row
still referenced by a ledger row cannot be deleted, and a ledger row that
already has a replay child cannot be deleted — including one such row in a
DELETE aborts the whole statement, deleting nothing. Both are excluded by
predicate rather than discovered by exception.
"""

from __future__ import annotations

from typing import Any

from cara.facades import DB
from cara.queues.delivery.QueueJobDeliveryStore import QueueJobDeliveryStore

__all__ = ["QueueOperationsStore"]


class QueueOperationsStore:
    """Operator-facing queries over the job tracker and the delivery ledger."""

    tracker_table = "job"
    ledger_table = "queue_job_delivery"

    # Tracker lifecycle vocabulary, as written by
    # ``cara.queues.tracking.JobTracker``.
    TRACKER_STATUS_PENDING = "pending"
    TRACKER_STATUS_PROCESSING = "processing"
    TRACKER_STATUS_SUCCESS = "success"
    TRACKER_STATUS_COMPLETED = "completed"
    TRACKER_STATUS_FAILED = "failed"
    TRACKER_STATUS_RETRYING = "retrying"

    #: "The job finished its work" is ONE outcome under two words: worker
    #: settlement writes ``completed`` (``_DeliverySettlement``, and the
    #: scheduler's tracked ticks), the ``Trackable`` hook of an inline run
    #: writes ``success``. A count that asks for one of them reads both, the
    #: same rule as ``JobTracker._success_statuses``: ``queue:monitor`` asked
    #: for ``success`` alone, so every job a worker settled was missing and
    #: "Completed" read 0 beside a failure rate of 100%.
    TRACKER_SUCCESS_STATUSES = (TRACKER_STATUS_COMPLETED, TRACKER_STATUS_SUCCESS)

    TERMINAL_LEDGER_STATUSES = (
        QueueJobDeliveryStore.STATUS_DEAD_LETTERED,
        QueueJobDeliveryStore.STATUS_EXPIRED,
    )

    # ── tracker (job) ─────────────────────────────────────────────────
    def list_distinct_queues_since(self, *, cutoff: Any) -> list[str]:
        """Distinct queue names touched since ``cutoff`` (NULL reads as 'default')."""
        rows = (
            DB.select(
                f"SELECT DISTINCT COALESCE(queue, 'default') AS queue "
                f"FROM {self.tracker_table} WHERE created_at >= %s",
                [cutoff],
            )
            or []
        )
        return sorted(str(self._value(row, "queue")) for row in rows)

    def count_jobs(
        self,
        *,
        queue: str | None = None,
        status: str | None = None,
        created_at_gte: Any | None = None,
    ) -> int:
        """Count tracker jobs matching the given filters.

        Either success word counts the whole success family
        (:attr:`TRACKER_SUCCESS_STATUSES`); every other status is itself.
        """
        conditions = ["1 = 1"]
        bindings: list[Any] = []
        if queue is not None:
            conditions.append("queue = %s")
            bindings.append(queue)
        if status in self.TRACKER_SUCCESS_STATUSES:
            conditions.append("status IN (%s, %s)")
            bindings.extend(self.TRACKER_SUCCESS_STATUSES)
        elif status is not None:
            conditions.append("status = %s")
            bindings.append(status)
        if created_at_gte is not None:
            conditions.append("created_at >= %s")
            bindings.append(created_at_gte)
        row = DB.select_one(
            f"SELECT COUNT(*) AS total FROM {self.tracker_table} "
            f"WHERE {' AND '.join(conditions)}",
            bindings,
        )
        return int(self._value(row or {}, "total") or 0)

    def count_jobs_by_queue_and_status(
        self, *, queues: list[str], created_at_gte: Any
    ) -> dict[str, dict[str, tuple[int, int]]]:
        """Tracker counts per queue and status, in ONE grouped query.

        ``{queue: {status: (all_rows, rows_created_since)}}``. A NULL queue is
        counted under ``default``, the name ``list_distinct_queues_since``
        lists it by: a per-queue ``queue = %s`` count never matched NULL, so
        that queue always read zero. ``queue:monitor`` issued five such counts
        per queue; this answers all of them at once.
        """
        rows = (
            DB.select(
                "SELECT COALESCE(queue, 'default') AS queue, status, "
                "COUNT(*) AS total, "
                "COUNT(*) FILTER (WHERE created_at >= %s) AS recent "
                f"FROM {self.tracker_table} "
                "WHERE COALESCE(queue, 'default') = ANY(%s::varchar[]) "
                "GROUP BY 1, 2",
                [created_at_gte, list(queues)],
            )
            or []
        )
        counts: dict[str, dict[str, tuple[int, int]]] = {}
        for row in rows:
            counts.setdefault(str(self._value(row, "queue")), {})[
                str(self._value(row, "status"))
            ] = (
                int(self._value(row, "total") or 0),
                int(self._value(row, "recent") or 0),
            )
        return counts

    def list_recent_failed_jobs(
        self, *, queue: str, cutoff: Any, limit: int
    ) -> list[dict]:
        """Recent failed tracker jobs for one queue, newest first.

        A NULL queue is listed under ``default``, as every monitor figure is.
        """
        return list(
            DB.select(
                f"SELECT id, public_id, name, queue, status, error, created_at "
                f"FROM {self.tracker_table} "
                "WHERE COALESCE(queue, 'default') = %s AND status = %s "
                "AND created_at >= %s ORDER BY created_at DESC LIMIT %s",
                [queue, self.TRACKER_STATUS_FAILED, cutoff, int(limit)],
            )
            or []
        )

    def list_failed_jobs_older_than(
        self, *, cutoff: Any, queue: str | None = None
    ) -> list[dict]:
        """Failed tracker jobs older than ``cutoff`` that the ledger has released.

        A row the ledger still references cannot be deleted
        (``queue_job_delivery_db_job_id_foreign`` is ``ON DELETE RESTRICT``),
        so it is excluded here rather than surfacing as a failed delete.
        """
        conditions = [
            "status = %s",
            "created_at < %s",
            f"NOT EXISTS (SELECT 1 FROM {self.ledger_table} "
            f"WHERE {self.ledger_table}.db_job_id = {self.tracker_table}.id)",
        ]
        bindings: list[Any] = [self.TRACKER_STATUS_FAILED, cutoff]
        if queue is not None:
            conditions.append("queue = %s")
            bindings.append(queue)
        return list(
            DB.select(
                f"SELECT id, public_id, name, queue, status, error, created_at "
                f"FROM {self.tracker_table} WHERE {' AND '.join(conditions)} "
                "ORDER BY created_at ASC",
                bindings,
            )
            or []
        )

    def delete_job(self, job_id: Any) -> int:
        """Delete one tracker job row by primary key; returns the row count."""
        return int(
            DB.statement(
                f"DELETE FROM {self.tracker_table} WHERE id = %s",
                [int(job_id)],
            )
            or 0
        )

    # ── delivery ledger (queue_job_delivery) ──────────────────────────
    #
    # "Dead-lettered" below means AWAITING REPLAY: a terminal row that has no
    # replay child yet. ``replay_from_ledger`` inserts the child and never
    # touches the source, so a replayed source keeps its status and its
    # ``updated_at`` until retention prunes it. Counting or listing it again
    # would hand every operator pass the same already-recovered work at the
    # head of an oldest-first window, starve everything behind it, and keep a
    # recovered incident's depth on the pager. A terminal CHILD is itself a row
    # without a child, so a replay that failed again is listed — once, as
    # itself.
    def list_dead_lettered_deliveries(
        self,
        *,
        queue: str | None = None,
        limit: int = 100,
        after: tuple[Any, str] | None = None,
    ) -> list[dict]:
        """Terminal ledger rows awaiting replay, oldest-stalled first.

        ``after`` is the ``(updated_at, job_id)`` of the last row of the
        previous page: a caller that must see past rows it decided to leave
        alone (a permanent failure stays terminal and unreplayed until
        retention) keyset-pages instead of re-reading one window forever.

        ``chain_replay_requested_by`` attributes a row to the replay that
        started its execution chain. A retry is a fresh ledger row with no
        replay columns of its own (the replay-audit CHECK and the unique
        ``replay_of`` index reserve them for the replay row itself), but it
        inherits the chain's ``db_job_id`` while every replay mints a new one,
        so each ``db_job_id`` holds at most one replay row: the chain root.
        """
        conditions = f"status IN (%s, %s) AND {self._awaiting_replay_condition()}"
        bindings: list[Any] = list(self.TERMINAL_LEDGER_STATUSES)
        if queue is not None:
            conditions += " AND queue = %s"
            bindings.append(queue)
        if after is not None:
            conditions += " AND (updated_at, job_id) > (%s, %s)"
            bindings.extend([after[0], str(after[1])])
        bindings.append(int(limit))
        return list(
            DB.select(
                "SELECT job_id, db_job_id, queue, status, terminal_reason, "
                "replay_of, replay_requested_by, "
                "(SELECT chain_root.replay_requested_by "
                f"FROM {self.ledger_table} AS chain_root "
                "WHERE chain_root.db_job_id = "
                f"{self.ledger_table}.db_job_id "
                "AND chain_root.replay_of IS NOT NULL LIMIT 1) "
                "AS chain_replay_requested_by, updated_at "
                f"FROM {self.ledger_table} WHERE {conditions} "
                "ORDER BY updated_at ASC, job_id ASC LIMIT %s",
                bindings,
            )
            or []
        )

    def find_dead_lettered_delivery(self, job_id: str) -> dict | None:
        """One terminal ledger row by ``job_id``; ``None`` when missing or live."""
        return DB.select_one(
            "SELECT job_id, db_job_id, queue, status, terminal_reason, "
            f"updated_at FROM {self.ledger_table} WHERE job_id = %s "
            "AND status IN (%s, %s)",
            [job_id, *self.TERMINAL_LEDGER_STATUSES],
        )

    def count_dead_lettered(
        self,
        *,
        queue: str | None = None,
        exclude_replayed_by: str | None = None,
        excluded_after_seconds: int = 0,
        completed_since: Any | None = None,
    ) -> int:
        """Count terminal ledger rows awaiting replay, optionally for one queue.

        ``completed_since`` keeps only the rows that went terminal at or after
        that instant (a timezone-aware datetime or an ISO-8601 string WITH its
        offset: ``completed_at`` is TIMESTAMPTZ), so "dead letters in the last
        day" reads the ledger the relay settles, never a table nobody writes.

        ``exclude_replayed_by`` drops the rows of chains that replayer already
        tried once (the chain root rule of ``list_dead_lettered_deliveries``)
        once they settled ``excluded_after_seconds`` ago: automation holds
        those for good, so an old one is history, while a fresh second
        failure is exactly what someone must still be told about.
        """
        conditions = f"status IN (%s, %s) AND {self._awaiting_replay_condition()}"
        bindings: list[Any] = list(self.TERMINAL_LEDGER_STATUSES)
        if queue is not None:
            conditions += " AND queue = %s"
            bindings.append(queue)
        if completed_since is not None:
            conditions += " AND completed_at >= %s"
            bindings.append(completed_since)
        if exclude_replayed_by is not None:
            conditions += (
                " AND NOT (completed_at < NOW() - make_interval(secs => %s) "
                f"AND EXISTS (SELECT 1 FROM {self.ledger_table} AS chain_root "
                f"WHERE chain_root.db_job_id = {self.ledger_table}.db_job_id "
                "AND chain_root.replay_of IS NOT NULL "
                "AND chain_root.replay_requested_by = %s))"
            )
            bindings.extend([int(excluded_after_seconds), exclude_replayed_by])
        row = DB.select_one(
            f"SELECT COUNT(*) AS total FROM {self.ledger_table} WHERE {conditions}",
            bindings,
        )
        return int(self._value(row or {}, "total") or 0)

    def count_dead_lettered_older_than(
        self, *, cutoff: Any, queue: str | None = None
    ) -> int:
        """Count exactly the rows ``delete_terminal_deliveries_older_than`` removes."""
        conditions = self._purgeable_ledger_conditions()
        bindings: list[Any] = [*self.TERMINAL_LEDGER_STATUSES, cutoff]
        if queue is not None:
            conditions += " AND queue = %s"
            bindings.append(queue)
        row = DB.select_one(
            f"SELECT COUNT(*) AS total FROM {self.ledger_table} WHERE {conditions}",
            bindings,
        )
        return int(self._value(row or {}, "total") or 0)

    def delete_terminal_deliveries_older_than(
        self, *, cutoff: Any, queue: str | None = None
    ) -> int:
        """Delete terminal ledger rows stalled since before ``cutoff``.

        Rows that already have a replay child are excluded: ``replay_of`` is
        ``ON DELETE RESTRICT``, so including one would abort the statement and
        delete nothing at all. So are rows whose terminal hook is still due or
        running (:meth:`_purgeable_ledger_conditions`).
        """
        conditions = self._purgeable_ledger_conditions()
        bindings: list[Any] = [*self.TERMINAL_LEDGER_STATUSES, cutoff]
        if queue is not None:
            conditions += " AND queue = %s"
            bindings.append(queue)
        return int(
            DB.statement(
                f"DELETE FROM {self.ledger_table} WHERE {conditions}",
                bindings,
            )
            or 0
        )

    def _purgeable_ledger_conditions(self) -> str:
        """Terminal, stalled since the cutoff, unreplayed, and its hooks settled.

        A dead-lettered or expired row is the outbox row of its ``failed()``
        callback until that callback completed or was quarantined; the
        retention prune (``prune_terminal``) waits for the same thing. Without
        this the purge deleted a row whose callback was still due, or running
        under a live hook lease, and the product's compensation never fired.
        No bindings: the count and the delete keep their binding order.
        """
        return (
            "status IN (%s, %s) AND updated_at < %s AND "
            "(post_hooks_completed_at IS NOT NULL OR "
            "post_hooks_quarantined_at IS NOT NULL) AND "
            f"{self._awaiting_replay_condition()}"
        )

    def _awaiting_replay_condition(self) -> str:
        """The row has no replay child — the one predicate every reader shares."""
        return QueueJobDeliveryStore._AWAITING_REPLAY_FILTER_TEMPLATE.format(
            table=self.ledger_table
        )

    @staticmethod
    def _value(row: Any, key: str) -> Any:
        """Read one column from a mapping row or an attribute-style row."""
        if isinstance(row, dict):
            return row.get(key)
        return getattr(row, key, None)
