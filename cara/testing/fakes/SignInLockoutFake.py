"""In-memory stand-in for ``cara.authentication.SignInLockoutStore``.

Same methods, same window and lock rules, one dict instead of the
``sign_in_lockout`` table, so a unit test exercises the real
``LoginAttemptTracker`` without a database::

    monkeypatch.setattr(tracker_module, "_lockouts", SignInLockoutFake())

The SQL itself is proved against Postgres by the store's own integration
test; this fake only has to agree with it.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from cara.authentication.SignInLockoutStore import SignInLockoutStore


class SignInLockoutFake:
    """``email_digest`` → row dict (``failures``, ``window_started_at``,
    ``locked_until``)."""

    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}

    def failures(self, digest: str, now: datetime, window_seconds: int) -> int:
        row = self.rows.get(digest)
        if row is None or row["window_started_at"] <= now - timedelta(
            seconds=window_seconds
        ):
            return 0
        return int(row["failures"])

    def locked_until(self, digest: str, now: datetime) -> datetime | None:
        row = self.rows.get(digest)
        if row is None or row["locked_until"] is None or row["locked_until"] <= now:
            return None
        return row["locked_until"]

    def record_failure(
        self,
        digest: str,
        now: datetime,
        *,
        window_seconds: int,
        lock_failures: int,
        lock_seconds: int,
    ) -> tuple[int, datetime | None]:
        row = self.rows.setdefault(
            digest, {"failures": 0, "window_started_at": now, "locked_until": None}
        )
        if row["window_started_at"] <= now - timedelta(seconds=window_seconds):
            row["failures"] = 0
            row["window_started_at"] = now
        row["failures"] += 1
        if row["failures"] >= lock_failures:
            row["locked_until"] = now + timedelta(seconds=lock_seconds)
        return row["failures"], row["locked_until"]

    def record_success(self, digest: str, now: datetime) -> None:
        row = self.rows.get(digest)
        if row is None:
            return
        if row["locked_until"] is None or row["locked_until"] <= now:
            del self.rows[digest]
        else:
            row["failures"] = 0

    def prune_expired(self, ended_before: datetime, batch_size: int) -> int:
        window_floor = ended_before - timedelta(
            seconds=SignInLockoutStore.MAX_WINDOW_SECONDS
        )
        expired = [
            digest
            for digest, row in self.rows.items()
            if row["window_started_at"] <= window_floor
            and (row["locked_until"] is None or row["locked_until"] <= ended_before)
        ][: int(batch_size)]
        for digest in expired:
            del self.rows[digest]
        return len(expired)

    def clear(self, digest: str) -> None:
        self.rows.pop(digest, None)
