"""The durable account counter of the login lockout (``sign_in_lockout``).

``LoginAttemptTracker`` keeps the per-source counters, the per-source locks
and the in-flight reservations in the cache; the ACCOUNT counter and the
account-wide lock live here, in the database, so a cache flush or failover
cannot hand a distributed guess a fresh budget (schema:
``cara.models.SignInLockout``).

Every write is one statement in autocommit: the tracker is called outside
any transaction (a rolled-back caller must not erase a counted miss), and a
miss is counted by ONE upsert that restarts an ended window, adds the miss
and engages the lock at the threshold atomically, so concurrent misses can
neither lose a count nor miss the lock.

Times are the caller's (``now``), never the server's ``NOW()``: the tracker
owns one clock for the window, the lock and the reservations alike.

Retention: a success, a password reset or an unlock deletes an address's row,
so the rows that stay are those of addresses nobody signs in to — a guessed
address that has no account, or one that is never used again. Once its
window and its lock have both ended such a row is inert (every read and the
next miss treat it as absent), and ``prune_expired`` deletes it in bounded
batches. The row holds no failure-window length, so the prune bounds it by
``MAX_WINDOW_SECONDS``, the longest window the tracker accepts: a window that
started that long before the cut has ended by it, whatever the deployment's
window is.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from cara.facades import DB

_TABLE = "sign_in_lockout"

#: The miss count after this miss: 1 when the stored window ended at or
#: before ``%s`` (the window floor), else one more than stored. Spelled once
#: and bound twice, because ``ON CONFLICT DO UPDATE`` evaluates every SET
#: item against the OLD row and cannot read a sibling's new value.
_NEXT_FAILURES = (
    "CASE WHEN lockout.window_started_at <= %s THEN 1 ELSE lockout.failures + 1 END"
)

_RECORD_FAILURE = (
    f"INSERT INTO {_TABLE} AS lockout "
    "(email_digest, failures, window_started_at, locked_until, created_at, updated_at) "
    "VALUES (%s, 1, %s, CASE WHEN 1 >= %s THEN %s::timestamptz END, %s, %s) "
    "ON CONFLICT (email_digest) DO UPDATE SET "
    f"failures = {_NEXT_FAILURES}, "
    "window_started_at = CASE WHEN lockout.window_started_at <= %s "
    "THEN EXCLUDED.window_started_at ELSE lockout.window_started_at END, "
    f"locked_until = CASE WHEN {_NEXT_FAILURES} >= %s "
    "THEN %s::timestamptz ELSE lockout.locked_until END, "
    "updated_at = EXCLUDED.updated_at "
    "RETURNING failures, locked_until"
)


_PRUNE_EXPIRED = (
    f"WITH expired AS (SELECT id FROM {_TABLE} "
    "WHERE window_started_at <= %s "
    "AND (locked_until IS NULL OR locked_until <= %s) "
    "ORDER BY id FOR UPDATE SKIP LOCKED LIMIT %s) "
    f"DELETE FROM {_TABLE} AS lockout USING expired WHERE lockout.id = expired.id"
)


class SignInLockoutStore:
    """Reads and writes of one address's row, by its identifier digest."""

    #: The longest failure window the tracker accepts (one day). The prune
    #: relies on it: a row does not record its window's length.
    MAX_WINDOW_SECONDS = 86_400
    #: The largest batch one prune statement deletes.
    MAX_PRUNE_BATCH = 5_000

    def failures(self, digest: str, now: datetime, window_seconds: int) -> int:
        """Misses counted in the window that is still open at ``now``."""
        row = DB.select_one(
            f"SELECT failures FROM {_TABLE} "
            "WHERE email_digest = %s AND window_started_at > %s",
            (digest, now - timedelta(seconds=window_seconds)),
        )
        return int(row["failures"]) if row else 0

    def locked_until(self, digest: str, now: datetime) -> datetime | None:
        """When the account lock ends, or ``None`` if it is not up at ``now``."""
        row = DB.select_one(
            f"SELECT locked_until FROM {_TABLE} "
            "WHERE email_digest = %s AND locked_until > %s",
            (digest, now),
        )
        return row["locked_until"] if row else None

    def record_failure(
        self,
        digest: str,
        now: datetime,
        *,
        window_seconds: int,
        lock_failures: int,
        lock_seconds: int,
    ) -> tuple[int, datetime | None]:
        """Count one miss; engage (or extend) the lock at ``lock_failures``.

        Returns the window's count after this miss and the row's lock end
        (possibly one already in the past)."""
        floor = now - timedelta(seconds=window_seconds)
        lock_end = now + timedelta(seconds=lock_seconds)
        row: dict[str, Any] | None = DB.select_one(
            _RECORD_FAILURE,
            (
                digest,
                now,
                lock_failures,
                lock_end,
                now,
                now,
                floor,
                floor,
                floor,
                lock_failures,
                lock_end,
            ),
        )
        if row is None:  # pragma: no cover - an upsert always returns its row
            raise RuntimeError("sign_in_lockout upsert returned no row")
        return int(row["failures"]), row["locked_until"]

    def record_success(self, digest: str, now: datetime) -> None:
        """A successful sign-in: the misses are forgiven. A row with no live
        lock goes; a live lock (a success that raced past the check) stays,
        with its count cleared."""
        DB.statement(
            f"DELETE FROM {_TABLE} WHERE email_digest = %s "
            "AND (locked_until IS NULL OR locked_until <= %s)",
            (digest, now),
        )
        DB.statement(
            f"UPDATE {_TABLE} SET failures = 0, updated_at = %s "
            "WHERE email_digest = %s AND failures > 0",
            (now, digest),
        )

    def prune_expired(self, ended_before: datetime, batch_size: int) -> int:
        """Delete one batch of rows whose window and lock both ended at or
        before ``ended_before``; returns the rows deleted.

        A miss racing the prune either holds the row (skipped, kept) or lands
        after it: on a deleted row it starts a fresh window at 1, which is
        what the ended window would have done; on a row it refreshed first,
        the locking read re-checks the predicate and keeps it."""
        size = int(batch_size)
        if size < 1 or size > self.MAX_PRUNE_BATCH:
            raise ValueError(
                f"sign_in_lockout prune batch must be between 1 and {self.MAX_PRUNE_BATCH}"
            )
        window_floor = ended_before - timedelta(seconds=self.MAX_WINDOW_SECONDS)
        return int(DB.statement(_PRUNE_EXPIRED, (window_floor, ended_before, size)) or 0)

    def clear(self, digest: str) -> None:
        """Drop the counter and the lock (a password reset or unlock link
        proved the inbox)."""
        DB.statement(f"DELETE FROM {_TABLE} WHERE email_digest = %s", (digest,))
