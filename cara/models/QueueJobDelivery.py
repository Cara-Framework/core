"""The queue delivery ledger, declared as a model.

``queue_job_delivery`` is the durable outbox and execution ledger behind
``cara.queues.delivery.QueueJobDeliveryStore``: one row per dispatched job,
carrying both the publish half (outbox → AMQP, leased by the relay) and the
execution half (consumer lease → terminal state → post hooks). The relay, the
workers and the hooks runner all synchronise exclusively through this table's
compare-and-set lease columns.

The class is a SCHEMA DECLARATION. Every write goes through the store's raw
SQL — the lease protocol is expressed in single-statement CAS updates that
model saves cannot represent — and nothing may route writes through the ORM.
It exists so ``make:migration`` generates this table like any other, instead
of every product hand-maintaining a private copy of ~230 lines of DDL behind
an escape marker.

State mached here, enforced below as CHECK constraints:

* ``status``: pending → processing → completed / retry_scheduled /
  dead_lettered / expired. A processing row holds a lease pair; a terminal
  row holds ``completed_at`` and no lease.
* ``publish_status``: pending → processing → published / failed, with the
  same lease-pair discipline on the publish columns.
* ``tenant_mode``: ``central`` rows carry no tenant, ``tenant`` rows a
  positive one — the queue-tenancy envelope contract.
* Replays: a replay row names its source, requester and reason together, and
  at most one replay may exist per source row.
"""

from __future__ import annotations

from cara.eloquent.models import Model
from cara.eloquent.schema import Schema


class QueueJobDelivery(Model):
    """Durable publish + execution ledger for every dispatched queue job."""

    __table__ = "queue_job_delivery"
    __primary_key__ = "job_id"

    __fillable__ = []

    __casts__ = {
        "db_job_id": "integer",
        "signed_envelope": "json",
        "tenant_id": "integer",
        "attempts": "integer",
        "crash_suspect": "bool",
        "ran_alone": "bool",
        "post_hooks_attempts": "integer",
        "publish_attempts": "integer",
        "lease_expires_at": "datetime",
        "completed_at": "datetime",
        "post_hooks_completed_at": "datetime",
        "post_hooks_lease_expires_at": "datetime",
        "post_hooks_quarantined_at": "datetime",
        "expires_at": "datetime",
        "available_at": "datetime",
        "publish_retry_at": "datetime",
        "publish_lease_expires_at": "datetime",
        "published_at": "datetime",
        "created_at": "datetime",
        "updated_at": "datetime",
    }

    @property
    def fields(self):
        """Define table fields for migration auto-generation."""
        return Schema.build(
            lambda field: (
                field.string("job_id", 64),
                field.big_integer("db_job_id"),
                field.string("replay_of", 64).nullable(),
                field.string("replay_requested_by", 200).nullable(),
                field.string("replay_reason", 1000).nullable(),
                field.char("payload_sha256", 64),
                field.jsonb("signed_envelope"),
                field.string("tenant_mode", 16),
                field.big_integer("tenant_id").nullable(),
                field.string("queue", 100),
                field.string("priority", 16),
                field.string("status", 24).default("pending"),
                field.integer("attempts").default(0),
                # An execution of this row ended with its worker dead (OOM,
                # SIGKILL): from then on it is claimed only by a worker that
                # runs nothing beside it, so its next death is its own.
                field.boolean("crash_suspect").default(False),
                # The current lease was taken by a worker running nothing
                # beside it (one consumer slot, or a multi-slot worker holding
                # its run-isolation gate), recorded AT THE CLAIM: recovery
                # charges a death to this row exactly when this is true.
                # Every statement that ends a lease clears it, so it is true
                # only while a lease taken alone is held.
                field.boolean("ran_alone").default(False),
                field.string("lease_token", 64).nullable(),
                field.datetime("lease_expires_at").nullable(),
                field.datetime("completed_at").nullable(),
                field.text("terminal_reason").nullable(),
                field.datetime("post_hooks_completed_at").nullable(),
                field.string("post_hooks_lease_token", 64).nullable(),
                field.datetime("post_hooks_lease_expires_at").nullable(),
                field.integer("post_hooks_attempts").default(0),
                field.datetime("post_hooks_quarantined_at").nullable(),
                field.text("post_hooks_last_error").nullable(),
                field.datetime("expires_at"),
                field.datetime("available_at"),
                field.string("publish_status", 16).default("pending"),
                field.integer("publish_attempts").default(0),
                field.datetime("publish_retry_at"),
                field.string("publish_lease_token", 64).nullable(),
                field.datetime("publish_lease_expires_at").nullable(),
                field.datetime("published_at").nullable(),
                field.text("last_publish_error").nullable(),
                # Durable UniqueJob key: at most one OPEN row per
                # (tenant scope, key) — refereed by the partial unique
                # index below, not by a plain UNIQUE, because terminal
                # rows must not block a re-dispatch.
                field.string("unique_key", 512).nullable(),
                # ``CoalescingJob`` key: a dispatch folds into a PENDING row
                # of the same (tenant scope, key) — never a running one — so
                # no uniqueness here; the fold is refereed under an advisory
                # lock (``_delivery_register``).
                field.string("coalesce_key", 512).nullable(),
                # The relay's fairness lane INSIDE one tenant (a seller's
                # channel, ``Queueable.relay_lane``): the claim round-robins
                # a tenant's lanes, so one channel's backlog never holds
                # another channel's work. ``''`` is the tenant's own lane.
                field.string("lane_key", 128).default(""),
                field.datetime("created_at"),
                field.datetime("updated_at"),
            )
        )

    # Constraint and index DDL the field DSL cannot state inline: named CHECK
    # state machines, the two RESTRICT foreign keys, and the partial/INCLUDE
    # indexes the store's hot paths scan. Names are load-bearing — the store's
    # error handling and the operators' runbooks reference them.
    __indexes__ = [
        {
            "name": "queue_job_delivery_status_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_status_check CHECK "
                "(status IN ('pending','processing','completed',"
                "'retry_scheduled','dead_lettered','expired'))"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_status_check"
            ),
        },
        {
            "name": "queue_job_delivery_publish_status_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_publish_status_check CHECK "
                "(publish_status IN ('pending','processing','published','failed'))"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_publish_status_check"
            ),
        },
        {
            "name": "queue_job_delivery_attempts_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_attempts_check "
                "CHECK (attempts >= 0)"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_attempts_check"
            ),
        },
        {
            "name": "queue_job_delivery_priority_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_priority_check CHECK "
                "(priority IN ('critical','high','default','low'))"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_priority_check"
            ),
        },
        {
            "name": "queue_job_delivery_publish_attempts_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_publish_attempts_check "
                "CHECK (publish_attempts >= 0)"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_publish_attempts_check"
            ),
        },
        {
            "name": "queue_job_delivery_post_hook_attempts_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_post_hook_attempts_check "
                "CHECK (post_hooks_attempts >= 0)"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_post_hook_attempts_check"
            ),
        },
        {
            "name": "queue_job_delivery_execution_state_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_execution_state_check CHECK ("
                "(status = 'processing' AND completed_at IS NULL "
                "AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL) OR "
                "(status = 'pending' AND completed_at IS NULL "
                "AND lease_token IS NULL AND lease_expires_at IS NULL) OR "
                "(status IN ('completed','retry_scheduled','dead_lettered','expired') "
                "AND completed_at IS NOT NULL "
                "AND lease_token IS NULL AND lease_expires_at IS NULL)"
                ")"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_execution_state_check"
            ),
        },
        {
            "name": "queue_job_delivery_publish_state_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_publish_state_check CHECK ("
                "(publish_status = 'processing' AND published_at IS NULL "
                "AND publish_lease_token IS NOT NULL "
                "AND publish_lease_expires_at IS NOT NULL) OR "
                "(publish_status = 'published' AND published_at IS NOT NULL "
                "AND publish_lease_token IS NULL "
                "AND publish_lease_expires_at IS NULL) OR "
                "(publish_status IN ('pending','failed') "
                "AND published_at IS NULL "
                "AND publish_lease_token IS NULL "
                "AND publish_lease_expires_at IS NULL)"
                ")"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_publish_state_check"
            ),
        },
        {
            "name": "queue_job_delivery_tenant_scope_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_tenant_scope_check CHECK ("
                "(tenant_mode = 'central' AND tenant_id IS NULL) OR "
                "(tenant_mode = 'tenant' AND tenant_id > 0)"
                ")"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_tenant_scope_check"
            ),
        },
        {
            "name": "queue_job_delivery_expiry_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_expiry_check "
                "CHECK (expires_at > available_at)"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_expiry_check"
            ),
        },
        {
            "name": "queue_job_delivery_db_job_id_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_db_job_id_check "
                "CHECK (db_job_id > 0)"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_db_job_id_check"
            ),
        },
        {
            "name": "queue_job_delivery_replay_not_self_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_replay_not_self_check "
                "CHECK (replay_of IS NULL OR replay_of <> job_id)"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_replay_not_self_check"
            ),
        },
        {
            "name": "queue_job_delivery_post_hook_lease_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_post_hook_lease_check CHECK ("
                "(post_hooks_lease_token IS NULL AND "
                "post_hooks_lease_expires_at IS NULL) OR "
                "(post_hooks_lease_token IS NOT NULL AND "
                "post_hooks_lease_expires_at IS NOT NULL "
                "AND status IN ('completed','dead_lettered','expired') "
                "AND post_hooks_completed_at IS NULL "
                "AND post_hooks_quarantined_at IS NULL)"
                ")"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_post_hook_lease_check"
            ),
        },
        {
            "name": "queue_job_delivery_post_hook_completed_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_post_hook_completed_check CHECK ("
                "post_hooks_completed_at IS NULL OR "
                "(post_hooks_lease_token IS NULL AND "
                "post_hooks_lease_expires_at IS NULL AND "
                "post_hooks_quarantined_at IS NULL)"
                ")"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_post_hook_completed_check"
            ),
        },
        {
            "name": "queue_job_delivery_post_hook_quarantine_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_post_hook_quarantine_check CHECK ("
                "post_hooks_quarantined_at IS NULL OR "
                "(post_hooks_completed_at IS NULL AND "
                "post_hooks_lease_token IS NULL AND "
                "post_hooks_lease_expires_at IS NULL)"
                ")"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_post_hook_quarantine_check"
            ),
        },
        {
            "name": "queue_job_delivery_replay_audit_check",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_replay_audit_check CHECK ("
                "(replay_of IS NULL AND replay_requested_by IS NULL "
                "AND replay_reason IS NULL) OR "
                "(replay_of IS NOT NULL AND replay_requested_by IS NOT NULL "
                "AND replay_reason IS NOT NULL)"
                ")"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_replay_audit_check"
            ),
        },
        {
            "name": "queue_job_delivery_db_job_id_foreign",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_db_job_id_foreign FOREIGN KEY "
                "(db_job_id) REFERENCES job(id) ON DELETE RESTRICT"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_db_job_id_foreign"
            ),
        },
        {
            "name": "queue_job_delivery_replay_of_foreign",
            "up": (
                "ALTER TABLE queue_job_delivery "
                "ADD CONSTRAINT queue_job_delivery_replay_of_foreign FOREIGN KEY "
                "(replay_of) REFERENCES queue_job_delivery(job_id) "
                "ON DELETE RESTRICT"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "DROP CONSTRAINT IF EXISTS queue_job_delivery_replay_of_foreign"
            ),
        },
        {
            # The relay's claim must not depend on when ANALYZE last ran.
            # ``status`` / ``publish_status`` describe the queue's moment: a
            # quiet ledger is sampled with no open row, and the next burst's
            # claim then prices every open-set index at one row, picks the
            # smallest (``open_expiry_idx``) and filters the whole open set
            # once per tenant — 5.8 s per claim at 20k open rows / 1,000
            # tenants, and the fleet published nothing for the 60-90 s until
            # autoanalyze caught up (stress 2026-11-12/13). Without a sample
            # the planner uses its fixed default selectivity, under which the
            # ordered tenant probes win at every moment (14-33 ms there).
            # Target 0 alone keeps the sample already taken through every
            # later ANALYZE, so the entry also clears it where the server can
            # without a lock: PostgreSQL 18 has ``pg_clear_attribute_stats``.
            # An older server only drops a sample by re-asserting the
            # column's type, and on 17 that is NO metadata-only step: it
            # rebuilt the ledger's indexes under ACCESS EXCLUSIVE (1.5 s on
            # 100k rows; the outbox stops for that long). There the sample
            # is left as it is and a NOTICE says so; it clears on the move to
            # 18 (cycle 3, 2026-11-14).
            "name": "queue_job_delivery_queue_state_statistics",
            "up": (
                "DO $$ DECLARE state_column record; BEGIN "
                "ALTER TABLE queue_job_delivery "
                "ALTER COLUMN status SET STATISTICS 0, "
                "ALTER COLUMN publish_status SET STATISTICS 0; "
                "FOR state_column IN SELECT n.nspname, c.relname, a.attname "
                "FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE a.attrelid = 'queue_job_delivery'::regclass "
                "AND a.attname IN ('status', 'publish_status') LOOP "
                "IF to_regprocedure("
                "'pg_clear_attribute_stats(text,text,text,boolean)') IS NOT NULL "
                "THEN PERFORM pg_clear_attribute_stats(state_column.nspname::text, "
                "state_column.relname::text, state_column.attname::text, false); "
                "ELSE RAISE NOTICE 'queue_job_delivery.%: sample kept (no lock-free "
                "clear before PostgreSQL 18)', state_column.attname; "
                "END IF; END LOOP; END $$"
            ),
            "down": (
                "ALTER TABLE queue_job_delivery "
                "ALTER COLUMN status SET STATISTICS -1, "
                "ALTER COLUMN publish_status SET STATISTICS -1"
            ),
        },
        {
            "name": "queue_job_delivery_publish_due_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_publish_due_idx "
                "ON queue_job_delivery "
                "(publish_status, publish_retry_at, available_at)"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_publish_due_idx",
        },
        {
            # The relay's fair claim: a recursive skip scan finds each tenant
            # with open rows in one (queue, priority) lane, a second one each
            # of that tenant's ``lane_key`` lanes, then each lane's oldest due
            # rows — index probes, never a walk of one tenant's or one
            # channel's backlog. Central rows share the tenant key 0.
            # CONCURRENTLY, like every index on the outbox: a locking build
            # would stop every dispatch for the length of the build.
            "name": "queue_job_delivery_lane_head_idx",
            "up": (
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS "
                "queue_job_delivery_lane_head_idx "
                "ON queue_job_delivery "
                "(queue, priority, (COALESCE(tenant_id, 0)), lane_key, "
                "available_at, created_at) "
                "WHERE status = 'pending' "
                "AND publish_status IN ('pending','processing')"
            ),
            "down": "DROP INDEX CONCURRENTLY IF EXISTS queue_job_delivery_lane_head_idx",
        },
        {
            # The fair claim's ENTRY points: the tenants, then each tenant's
            # lanes, with a DUE head in one (queue, priority) lane. The due
            # instant (past release and publish backoff,
            # ``_DeliveryClaim._DUE_AT`` verbatim) is a key column, so a
            # tenant or a lane holding only future rows — a retry storm's
            # backoffs, a debounce wave — is skipped inside the index walk,
            # never probed by the plan's recursion (471 ms at 50k such
            # tenants, and again 474 ms at 50k such central webhook shop
            # lanes, perf c2 2026-11-14). CONCURRENTLY: see above.
            "name": "queue_job_delivery_due_lane_idx",
            "up": (
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS "
                "queue_job_delivery_due_lane_idx "
                "ON queue_job_delivery "
                "(queue, priority, (COALESCE(tenant_id, 0)), lane_key, "
                "(GREATEST(available_at, publish_retry_at))) "
                "WHERE status = 'pending' "
                "AND publish_status IN ('pending','processing')"
            ),
            "down": "DROP INDEX CONCURRENTLY IF EXISTS queue_job_delivery_due_lane_idx",
        },
        {
            # The fair claim's round robin: when one queue last published a
            # row of one tenant (newest ``published_at``, one backward probe).
            "name": "queue_job_delivery_tenant_served_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_tenant_served_idx "
                "ON queue_job_delivery "
                "(queue, (COALESCE(tenant_id, 0)), published_at) "
                "WHERE published_at IS NOT NULL"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_tenant_served_idx",
        },
        {
            "name": "queue_job_delivery_broker_window_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_broker_window_idx "
                "ON queue_job_delivery "
                "(queue, publish_status, publish_lease_expires_at) "
                "WHERE status IN ('pending','processing') "
                "AND publish_status IN ('processing','published')"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_broker_window_idx",
        },
        {
            "name": "queue_job_delivery_execution_lease_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_execution_lease_idx "
                "ON queue_job_delivery (status, lease_expires_at)"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_execution_lease_idx",
        },
        {
            "name": "queue_job_delivery_active_stats_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_active_stats_idx "
                "ON queue_job_delivery (queue, status) INCLUDE "
                "(available_at, publish_status, publish_lease_expires_at, "
                "lease_expires_at) WHERE status IN ('pending','processing')"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_active_stats_idx",
        },
        {
            # The expiry sweep (``expire_due``, every relay cycle) reads open
            # rows past their envelope expiry. Keyed on ``(expires_at,
            # status)`` over the whole table, every probe walked the entry of
            # every retained row whose envelope had expired — 317k entries,
            # ~2k pages a call, 260 ms p50 at 2.5 calls a second (live
            # 2026-11-12). Open rows only, it reads what can still expire.
            "name": "queue_job_delivery_open_expiry_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_open_expiry_idx "
                "ON queue_job_delivery (expires_at) "
                "WHERE status IN ('pending','processing')"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_open_expiry_idx",
        },
        {
            "name": "queue_job_delivery_terminal_retention_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_terminal_retention_idx "
                "ON queue_job_delivery (status, completed_at) "
                "WHERE completed_at IS NOT NULL"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_terminal_retention_idx",
        },
        {
            "name": "queue_job_delivery_queue_terminal_stats_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS "
                "queue_job_delivery_queue_terminal_stats_idx "
                "ON queue_job_delivery (queue, completed_at, status) "
                "WHERE completed_at IS NOT NULL"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_queue_terminal_stats_idx",
        },
        {
            "name": "queue_job_delivery_post_hook_due_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_post_hook_due_idx "
                "ON queue_job_delivery "
                "(post_hooks_lease_expires_at, completed_at) "
                "WHERE post_hooks_completed_at IS NULL "
                "AND post_hooks_quarantined_at IS NULL "
                "AND status IN ('completed','dead_lettered','expired')"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_post_hook_due_idx",
        },
        {
            "name": "queue_job_delivery_post_hook_stats_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_post_hook_stats_idx "
                "ON queue_job_delivery (queue, post_hooks_quarantined_at) "
                "WHERE post_hooks_completed_at IS NULL "
                "AND status IN ('completed','dead_lettered','expired')"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_post_hook_stats_idx",
        },
        {
            "name": "queue_job_delivery_db_job_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_db_job_idx "
                "ON queue_job_delivery (db_job_id)"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_db_job_idx",
        },
        {
            "name": "queue_job_delivery_tenant_audit_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_tenant_audit_idx "
                "ON queue_job_delivery (tenant_id, created_at) "
                "WHERE tenant_mode = 'tenant'"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_tenant_audit_idx",
        },
        {
            # The scheduler watchdog's "seconds since the last publish"
            # (``outbox_health_metrics``): one backward probe, never a walk
            # of every published row in the retained ledger.
            "name": "queue_job_delivery_last_publish_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_last_publish_idx "
                "ON queue_job_delivery (published_at) "
                "WHERE published_at IS NOT NULL"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_last_publish_idx",
        },
        {
            # The relay gauge's "dead letters awaiting replay": an index-only
            # read of the failed rows, anti-joined to ``replay_idx`` — never
            # a walk of their heap pages (``delivery_metrics``).
            "name": "queue_job_delivery_awaiting_replay_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_awaiting_replay_idx "
                "ON queue_job_delivery (status, job_id) "
                "WHERE status IN ('dead_lettered','expired')"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_awaiting_replay_idx",
        },
        {
            # The relay gauge's publish quarantine; the predicate is the
            # store's ``_PUBLISH_QUARANTINE_FILTER`` verbatim.
            "name": "queue_job_delivery_publish_quarantine_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS queue_job_delivery_publish_quarantine_idx "
                "ON queue_job_delivery (job_id) "
                "WHERE status = 'dead_lettered' "
                "AND starts_with(terminal_reason, 'publish_envelope_invalid:')"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_publish_quarantine_idx",
        },
        {
            "name": "queue_job_delivery_replay_idx",
            "up": (
                "CREATE UNIQUE INDEX IF NOT EXISTS queue_job_delivery_replay_idx "
                "ON queue_job_delivery (replay_of) WHERE replay_of IS NOT NULL"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_replay_idx",
        },
        {
            "name": "queue_job_delivery_open_unique_key_idx",
            "up": (
                "CREATE UNIQUE INDEX IF NOT EXISTS "
                "queue_job_delivery_open_unique_key_idx "
                "ON queue_job_delivery "
                "(tenant_mode, COALESCE(tenant_id, 0), unique_key) "
                "WHERE unique_key IS NOT NULL "
                "AND status IN ('pending','processing')"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_open_unique_key_idx",
        },
        {
            # The fold's probe: the waiting deliveries of one coalesce key,
            # earliest due first. Only pending rows: a running one never
            # absorbs a dispatch (``CoalescingJob``).
            "name": "queue_job_delivery_pending_coalesce_key_idx",
            "up": (
                "CREATE INDEX IF NOT EXISTS "
                "queue_job_delivery_pending_coalesce_key_idx "
                "ON queue_job_delivery "
                "(tenant_mode, COALESCE(tenant_id, 0), coalesce_key, available_at) "
                "WHERE coalesce_key IS NOT NULL AND status = 'pending'"
            ),
            "down": "DROP INDEX IF EXISTS queue_job_delivery_pending_coalesce_key_idx",
        },
    ]
