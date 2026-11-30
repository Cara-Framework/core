"""The ``sign_in_lockout`` table, declared as a model.

The durable half of ``cara.authentication.LoginAttemptTracker``: one row per
address that has missed a password, keyed by the tracker's deployment-keyed
digest (the address itself is never stored). It holds the ACCOUNT counter —
the misses across every source inside the failure window — and the
account-wide lock it engages. Both used to live only in the cache, so a cache
flush or failover handed a distributed guess a fresh budget against an
account that was locked a moment earlier.

What stays in the cache, on purpose: the per-source counters and locks (the
DoS-safe lock lands on the attempt's network; losing them costs one source a
fresh five-guess budget, bounded by the account counter here) and the
in-flight reservations (transient by construction, they free themselves
within a minute).

Written only by ``cara.authentication.SignInLockoutStore`` through raw SQL:
the failure count is ONE atomic upsert, which model saves cannot express.
"""

from __future__ import annotations

from cara.eloquent.models import Model
from cara.eloquent.schema import Schema


class SignInLockout(Model):
    """One address's misses in the current window and its account lock."""

    __table__ = "sign_in_lockout"
    __primary_key__ = "id"

    __fillable__ = [
        "email_digest",
        "failures",
        "window_started_at",
        "locked_until",
    ]

    __casts__ = {
        "failures": "integer",
        "window_started_at": "datetime",
        "locked_until": "datetime",
        "created_at": "datetime",
        "updated_at": "datetime",
    }

    @property
    def fields(self):
        """Define table fields for migration auto-generation."""
        return Schema.build(
            lambda field: (
                field.big_increments("id"),
                # ``LoginAttemptTracker.identifier_digest``: HMAC-SHA256 hex.
                field.string("email_digest", 64).unique(),
                # Misses since ``window_started_at``; a miss after the window
                # ended starts a new window at 1.
                field.integer("failures").default(0),
                field.datetime("window_started_at"),
                # The account-wide lock; NULL or past means not locked.
                field.datetime("locked_until").nullable(),
                field.timestamps(),
                field.check(
                    "failures >= 0 AND length(email_digest) = 64",
                    name="sign_in_lockout_shape_check",
                ),
            )
        )
