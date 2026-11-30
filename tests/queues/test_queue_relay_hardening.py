import importlib
import os
import subprocess
import threading
from contextlib import contextmanager
from types import SimpleNamespace

import pendulum
import pytest

from cara.commands.core.QueueHooksCommand import QueueHooksCommand
from cara.commands.core.QueueRelayCommand import QueueRelayCommand
from cara.commands.core.QueueStatsCommand import QueueStatsCommand
from cara.exceptions import QueueException
from cara.queues.delivery import QueueJobDeliveryStore
from cara.queues.drivers.AMQPDriver import AMQPDriver
from cara.queues.tracking import JobTracker


def test_relay_roles_resolve_independent_metrics_ports(monkeypatch):
    module = importlib.import_module("cara.commands.core.QueueRelayCommand")
    ports = {
        "metrics.relay_port": 9402,
        "metrics.hooks_port": 9403,
    }
    monkeypatch.setattr(module, "config", lambda key, default=0: ports.get(key, default))

    relay = QueueRelayCommand.__new__(QueueRelayCommand)
    hooks = QueueHooksCommand.__new__(QueueHooksCommand)

    assert relay._metrics_port() == 9402
    assert hooks._metrics_port() == 9403


def test_relay_readiness_tracks_runtime_failure_not_quarantined_work_item():
    command = QueueRelayCommand.__new__(QueueRelayCommand)

    assert command._iteration_is_healthy(
        None,
        {"published": 1, "retried": 0, "quarantined": 0},
    )
    assert not command._iteration_is_healthy(
        None,
        {"published": 0, "retried": 1, "quarantined": 0},
    )
    assert command._iteration_is_healthy(
        None,
        {"published": 0, "retried": 0, "quarantined": 1},
    )
    assert command._iteration_has_failures(
        {"published": 0, "retried": 0, "quarantined": 1}
    )


def test_idle_publisher_services_heartbeats_before_reuse():
    driver = AMQPDriver.__new__(AMQPDriver)
    driver._tls = threading.local()
    connection = SimpleNamespace(is_open=True, process_data_events=lambda **_: None)
    channel = SimpleNamespace(is_open=True)
    driver.connection = connection
    driver.channel = channel

    calls = []
    connection.process_data_events = lambda *, time_limit: calls.append(time_limit)

    driver._acquire_thread_connection("amqp://unused", {})

    assert calls == [0]
    assert driver.connection is connection
    assert driver.channel is channel


def test_idle_publisher_discards_a_heartbeat_failed_connection():
    driver = AMQPDriver.__new__(AMQPDriver)
    driver._tls = threading.local()
    connection = SimpleNamespace(
        is_open=True,
        close=lambda: None,
        process_data_events=lambda **_: (_ for _ in ()).throw(
            ConnectionResetError("broker closed idle socket")
        ),
    )
    channel = SimpleNamespace(is_open=True, close=lambda: None)
    driver.connection = connection
    driver.channel = channel

    driver.maintain_publisher_connection()

    assert driver.connection is None
    assert driver.channel is None


def test_hook_readiness_separates_service_health_from_failed_work_items():
    command = QueueHooksCommand.__new__(QueueHooksCommand)

    assert command._iteration_is_healthy(
        None,
        {"completed": 1, "failed": 0},
    )
    failed = {"completed": 0, "failed": 1, "quarantined": 1}
    assert command._iteration_is_healthy(None, failed)
    assert command._iteration_has_failures(failed)


def test_terminal_hook_outbox_skips_instantiation_without_callback(monkeypatch):
    store = QueueJobDeliveryStore.__new__(QueueJobDeliveryStore)
    store.options = {"signing_keys": {}, "allowed_job_prefixes": ()}
    store.claim_terminal_hooks = lambda _job_id: SimpleNamespace(
        outcome="claimed",
        lease_token="hook-lease",
        signed_envelope=b"{}",
        status=QueueJobDeliveryStore.STATUS_DEAD_LETTERED,
        terminal_reason="constructor rejected legacy state",
    )
    completed = []
    store.complete_terminal_hooks = lambda job_id, token: completed.append(
        (job_id, token)
    )

    serializer = importlib.import_module(
        "cara.queues.serializers.SignedJsonJobSerializer"
    ).SignedJsonJobSerializer
    monkeypatch.setattr(
        serializer,
        "inspect_envelope",
        lambda *_args, **_kwargs: {"payload": {}},
    )

    class NoFailureHook:
        pass

    monkeypatch.setattr(
        serializer,
        "deserialize_verified",
        lambda *_args, **_kwargs: {
            "obj": NoFailureHook,
            "args": (),
            "init_kwargs": {"unexpected": "runtime state"},
        },
    )
    instantiation = importlib.import_module("cara.queues.JobInstantiation")
    monkeypatch.setattr(
        instantiation,
        "instantiate_job",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("job without failed() must not be instantiated")
        ),
    )

    assert store.process_terminal_hooks("job-id") is True
    assert completed == [("job-id", "hook-lease")]


def test_hook_timeout_is_immediately_deferred_instead_of_waiting_for_stale_lease(
    monkeypatch,
):
    deferred = []
    driver = SimpleNamespace(
        delivery_store=SimpleNamespace(hook_timeout_seconds=5),
        due_terminal_hook_ids=lambda: ["hook-job-id"],
        defer_terminal_hook_process_failure=lambda job_id, *, error: (
            deferred.append((job_id, error)) or "deferred"
        ),
        refresh_delivery_metrics=lambda: {
            "hooks": {"failed": 1, "stale": 0, "quarantined": 0}
        },
    )
    hooks_module = importlib.import_module("cara.commands.core.QueueHooksCommand")
    monkeypatch.setattr(
        hooks_module,
        "_delivery_settle_callbackless_terminal_hook",
        lambda *_args: "isolate",
    )
    monkeypatch.setattr(
        hooks_module,
        "_run_child",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            subprocess.TimeoutExpired("queue:hook", 20)
        ),
    )

    result = QueueHooksCommand._run_isolated_hooks(driver, threading.Event())

    assert deferred == [("hook-job-id", "isolated terminal-hook process timed out")]
    assert result["failed"] == 1
    assert result["deferred"] == 1


def test_hook_live_lease_child_exit_is_skipped_without_stealing_lease(
    monkeypatch,
):
    driver = SimpleNamespace(
        delivery_store=SimpleNamespace(hook_timeout_seconds=5),
        due_terminal_hook_ids=lambda: ["hook-job-id"],
        defer_terminal_hook_process_failure=lambda *_args, **_kwargs: (
            _ for _ in ()
        ).throw(AssertionError("live lease must not be deferred")),
        refresh_delivery_metrics=lambda: {
            "hooks": {"failed": 0, "stale": 0, "quarantined": 0}
        },
    )
    hooks_module = importlib.import_module("cara.commands.core.QueueHooksCommand")
    monkeypatch.setattr(
        hooks_module,
        "_delivery_settle_callbackless_terminal_hook",
        lambda *_args: "isolate",
    )
    monkeypatch.setattr(
        hooks_module,
        "_run_child",
        lambda *_args, **_kwargs: getattr(os, "EX_TEMPFAIL", 75),
    )

    result = QueueHooksCommand._run_isolated_hooks(driver, threading.Event())

    assert result["skipped"] == 1
    assert result["failed"] == 0


class _HookDB:
    def __init__(self, *, attempts=0, last_error=None):
        self.row = {
            "post_hooks_completed_at": None,
            "post_hooks_lease_token": "lease-token",
            "post_hooks_attempts": attempts,
            "post_hooks_quarantined_at": None,
            "post_hooks_last_error": last_error,
        }
        self.statements = []

    @contextmanager
    def transaction(self):
        yield self

    def select_one(self, _sql, _params=None):
        return dict(self.row)

    def statement(self, sql, params):
        self.statements.append((sql, params))
        self.row["post_hooks_attempts"] = params[0]
        if "post_hooks_quarantined_at = %s" in sql:
            self.row["post_hooks_quarantined_at"] = params[1]
        else:
            self.row["post_hooks_last_error"] = params[2]
        return 1


class _Application:
    def __init__(self, db):
        self.db = db

    def has(self, key):
        return key == "DB"

    def make(self, key):
        assert key == "DB"
        return self.db


def _store(db, **options):
    return QueueJobDeliveryStore(
        _Application(db),
        SimpleNamespace(),
        {"canonical_queues": ("sync", "connector"), **options},
    )


def test_hook_process_failure_counts_new_attempt_after_claim_clears_old_error():
    db = _HookDB(attempts=1, last_error=None)
    store = _store(db)

    outcome = store.defer_terminal_hook_process_failure(
        "hook-job-id",
        error="Authorization: Bearer secret-token\x00",
    )

    assert outcome == "deferred"
    assert db.row["post_hooks_attempts"] == 2
    persisted_error = db.statements[0][1][2]
    assert "secret-token" not in persisted_error
    assert "\x00" not in persisted_error


def test_hook_parent_does_not_double_count_child_self_deferral():
    db = _HookDB(attempts=2, last_error="child already deferred")
    store = _store(db)

    outcome = store.defer_terminal_hook_process_failure(
        "hook-job-id",
        error="child exited nonzero",
    )

    assert outcome == "already_deferred"
    assert db.statements == []


def test_hook_failure_is_quarantined_at_bounded_attempt_limit():
    db = _HookDB(attempts=1)
    store = _store(db, delivery_hook_max_attempts=2)

    outcome = store.defer_terminal_hook_process_failure(
        "hook-job-id",
        error="permanent failure",
    )

    assert outcome == "quarantined"
    assert db.row["post_hooks_attempts"] == 2
    assert isinstance(db.row["post_hooks_quarantined_at"], pendulum.DateTime)


class _SettlementDB:
    def __init__(self):
        self.row = {
            "job_id": "settled-job-id",
            "status": "processing",
            "lease_token": "execution-lease",
            "completed_at": None,
            "post_hooks_completed_at": None,
            "post_hooks_quarantined_at": None,
            "post_hooks_lease_token": None,
            "post_hooks_lease_expires_at": None,
        }
        self.statements = []

    def select_one(self, sql, params):
        # The settlement and its relay wake-up are one statement.
        self.statements.append(sql)
        assert sql.startswith(
            "WITH settled AS (UPDATE queue_job_delivery SET status = %s"
        )
        assert sql.endswith("SELECT settled.job_id, pg_notify(%s, '') FROM settled")
        if (
            self.row["status"] != params[6]
            or self.row["lease_token"] != params[7]
            or self.row["job_id"] != params[5]
        ):
            return None
        self.row.update(
            {
                "status": params[0],
                "completed_at": params[1],
                "lease_token": None,
                "post_hooks_completed_at": (
                    self.row["post_hooks_completed_at"] or params[3]
                ),
            }
        )
        return {"job_id": self.row["job_id"]}

    def select(self, sql, params):
        assert "post_hooks_completed_at IS NULL" in sql
        due = (
            self.row["status"] in params[0]
            and self.row["post_hooks_completed_at"] is None
            and self.row["post_hooks_quarantined_at"] is None
        )
        return [{"job_id": self.row["job_id"]}] if due else []


@pytest.mark.parametrize(
    ("status", "hook_due"),
    [
        ("completed", False),
        ("retry_scheduled", False),
        ("dead_lettered", True),
        ("expired", True),
    ],
)
def test_only_statuses_with_a_failed_hook_enter_the_hook_outbox(status, hook_due):
    # ``queue:hooks`` boots one interpreter per due row; a row with no
    # callback to run must be settled with its hook phase already complete.
    db = _SettlementDB()
    store = _store(db)

    if status == "retry_scheduled":
        store.mark_retry_scheduled("settled-job-id", "execution-lease", db=db)
    else:
        store._settle("settled-job-id", "execution-lease", status, db=db)

    assert len(db.statements) == 1, "the hook stamp rides the settlement write"
    assert db.row["status"] == status
    assert (db.row["post_hooks_completed_at"] is None) is hook_due
    assert store.due_terminal_hook_ids() == (["settled-job-id"] if hook_due else [])


class _PublishReleaseDB:
    def __init__(self, affected):
        self.affected = affected
        self.params = None

    def statement(self, _sql, params):
        self.params = params
        return self.affected


def test_publish_retry_release_reports_cas_loss_and_redacts_persisted_error():
    db = _PublishReleaseDB(0)
    store = _store(db)

    released = store._release_publish(
        "publish-job-id",
        "publish-lease",
        0,
        "api_key=super-secret\x00",
    )

    assert released is False
    assert "super-secret" not in db.params[3]
    assert "\x00" not in db.params[3]


class _PriorityClaimDB:
    """Serves the claim's two statements: a plan of one row, an empty reserve."""

    def __init__(self):
        self.sql = None
        self.params = None
        self.reserve_sql = None
        self.reserve_params = None
        self.lock_keys = None

    @contextmanager
    def transaction(self):
        yield self

    def advisory_xact_lock(self, *keys):
        self.lock_keys = list(keys)

    def select_one(self, sql, params):
        if sql.startswith("WITH RECURSIVE settings AS"):
            self.sql = sql
            self.params = params
            return {"planned": [["job-1", "sync"]]}
        assert self.lock_keys is not None, "the reserve runs under its lock"
        self.reserve_sql = sql
        self.reserve_params = params
        return None


def test_priority_claim_uses_bounded_indexed_queue_lane_heads():
    db = _PriorityClaimDB()
    store = _store(db, delivery_priority_aging_seconds=120)

    assert store._claim_next_publish() is None
    # The PLAN: the tenant-fair ranking, a recursive skip scan over the
    # tenants with due work. It takes no lock and leases nothing.
    assert db.sql.startswith("WITH RECURSIVE settings AS")
    assert "SKIP LOCKED" not in db.sql
    assert "UPDATE" not in db.sql
    assert "tenant_keys(queue, priority, base_rank, tenant_key) AS" in db.sql
    assert (
        "tenant_best.is_oldest DESC, tenant_best.held + tenant_best.tenant_turn, "
        "tenant_best.last_served_at NULLS FIRST" in db.sql
    )
    # Turn-based round robin: each tenant offers up to its share of the
    # plan, never past what its tenant window leaves the lane.
    assert "PARTITION BY heads.queue, heads.tenant_key" in db.sql
    assert "WHERE tenant_best.tenant_turn <= tenant_best.share" in db.sql
    assert "LIMIT GREATEST(1, CASE WHEN settings.tenant_window <= 0" in db.sql
    assert "priority_lanes(priority, base_rank) AS (VALUES" in db.sql
    assert "('critical', 0)" in db.sql
    assert "('high', 1)" in db.sql
    assert "('default', 2)" in db.sql
    assert "('low', 3)" in db.sql
    assert "CROSS JOIN LATERAL" in db.sql
    assert "delivery.queue = eligible_queues.queue" in db.sql
    assert "delivery.priority = priority_lanes.priority" in db.sql
    assert db.params[1] == 120
    assert db.params[2] == 2
    assert db.params[3] == 0
    # No urgent slots unless configured: the tenant window binds every row.
    assert db.params[4] == 0
    # A single-row claim plans two candidates per queue (slack for rows a
    # concurrent relay reserves first).
    assert db.params[5] == 2
    assert "eligible_queues AS" in db.sql
    assert "unnest(%s::varchar[])" in db.sql
    assert db.params[6] == ["connector", "sync"]
    assert "outstanding.publish_lease_expires_at > settings.now" in db.sql
    assert "settings.broker_window - " in db.sql
    assert "WHERE queue_room.room + settings.critical_reserve > 0" in db.sql
    assert "WHERE eligible_queues.room > 0 OR priority_lanes.base_rank = 0" in db.sql
    assert "WHERE EXISTS" not in db.sql
    assert "status IN ('pending', 'processing')" in db.sql
    # The RESERVE: serialized per queue (the planned queues only, never one
    # global lock), it re-reads the window and leases in plan order.
    assert db.lock_keys == ["queue_job_delivery:publish-window:sync"]
    assert "WHERE reserved.queue_rank <= reserved.room" in db.reserve_sql
    assert "UPDATE queue_job_delivery AS delivery" in db.reserve_sql
    assert "unnest(%s::varchar[]) WITH ORDINALITY" in db.reserve_sql
    assert db.reserve_params[4] == 1  # a single-row claim leases one row
    assert db.reserve_params[5] == ["sync"]
    assert db.reserve_params[7] == ["job-1"]


def test_tenant_urgent_slots_are_off_by_default_and_bounded():
    # Off unless an application asks: an upgrade changes no claim.
    assert _store(_PriorityClaimDB()).tenant_urgent_slots_per_queue == 0
    store = _store(
        _PriorityClaimDB(),
        delivery_tenant_window_per_queue=1,
        delivery_tenant_urgent_slots_per_queue=1,
    )
    assert store.tenant_urgent_slots_per_queue == 1
    with pytest.raises(QueueException):
        _store(_PriorityClaimDB(), delivery_tenant_urgent_slots_per_queue=-1)


def test_urgent_slots_open_past_the_tenant_window_for_declared_urgent_rows_only():
    """A tenant's ``high``/``critical`` head may go past its tenant window by
    the urgent slots; its default/low heads stop at the window. The DECLARED
    lane decides (``lane_keys.base_rank``), never the aged tier, so a
    backlog that aged up cannot take the urgent slots too."""
    db = _PriorityClaimDB()
    store = _store(
        db,
        delivery_broker_window_per_queue=2,
        delivery_tenant_window_per_queue=1,
        delivery_tenant_urgent_slots_per_queue=1,
    )

    assert store._claim_next_publish() is None
    assert db.params[2:5] == [2, 1, 1]
    assert "%s::integer AS urgent_slots" in db.sql
    heads_filter = db.sql.split(") AS head ", 1)[1].split("oldest AS", 1)[0]
    assert "COALESCE(outstanding.held, 0) < settings.tenant_window " in heads_filter
    assert (
        "+ CASE WHEN lane_keys.base_rank = 0 "
        "THEN settings.urgent_slots + settings.critical_reserve "
        "WHEN lane_keys.base_rank = 1 "
        "THEN settings.urgent_slots ELSE 0 END" in heads_filter
    )
    # The aged tier only ORDERS heads; it never widens the window.
    assert "aging_seconds" not in heads_filter
    # The reserve re-checks the same window by the DECLARED priority.
    # counting the same tenant's batch rows ahead of each row.
    assert "(CASE delivery.priority WHEN 'critical' THEN 0 WHEN 'high' THEN 1 " in (
        db.reserve_sql
    )
    assert (
        "ELSE counted.ahead_bulk END) < settings.tenant_window + CASE WHEN "
        "counted.declared_rank = 0 " in db.reserve_sql
    )
    assert db.reserve_params[1:4] == [2, 1, 1]
    # The broker window still bounds the whole queue, urgent or not.
    assert "WHERE reserved.queue_rank <= reserved.room" in db.reserve_sql


class _DeliveryMetricsDB:
    def __init__(self):
        self.sql = None
        self.params = None
        self.aggregate_sql = None

    def select_one(self, sql, params):
        self.aggregate_sql = sql
        self.params = params
        return {
            "priority_critical_pending": 2,
            "priority_critical_oldest_due_age": 45,
            "priority_high_pending": 3,
            "priority_high_oldest_due_age": 90,
            "priority_default_pending": 5,
            "priority_default_oldest_due_age": 180,
            "priority_low_pending": 8,
            "priority_low_oldest_due_age": 360,
            "broker_max_outstanding": 2,
        }

    def select(self, sql, params):
        self.sql = sql
        return [
            {
                "queue": "sync",
                "pending": 4,
                "processing": 2,
                "broker_outstanding": 3,
                "completed_5m": 30,
                "oldest_due_age": 12,
            }
        ]


def test_delivery_metrics_expose_bounded_priority_slo_and_broker_window():
    db = _DeliveryMetricsDB()
    snapshot = _store(
        db,
        delivery_priority_aging_seconds=120,
        delivery_broker_window_per_queue=2,
    ).delivery_metrics()

    assert snapshot["priority_backlog"] == {
        "critical": {
            "pending": 2,
            "oldest_due_age": 45.0,
            "latency_budget": 120,
        },
        "high": {
            "pending": 3,
            "oldest_due_age": 90.0,
            "latency_budget": 240,
        },
        "default": {
            "pending": 5,
            "oldest_due_age": 180.0,
            "latency_budget": 360,
        },
        "low": {
            "pending": 8,
            "oldest_due_age": 360.0,
            "latency_budget": 480,
        },
    }
    assert snapshot["broker_window"] == {
        "max_outstanding": 2,
        "limit": 2,
    }
    assert snapshot["lane_backlog"]["sync"] == {
        "pending": 4,
        "processing": 2,
        "broker_outstanding": 3,
        "oldest_due_age": 12.0,
        "throughput_per_second": 0.1,
    }
    assert "MIN(available_at) FILTER" in db.aggregate_sql
    assert "GROUP BY window_row.queue" in db.aggregate_sql
    assert "GROUP BY queue" in db.sql


class _DeliveryStatsDB:
    def __init__(self):
        self.calls = []

    def select_one(self, sql, params):
        self.calls.append((sql, params))
        if "AS active_total" in sql:
            return {
                "active_total": 3,
                "pending": 2,
                "processing": 1,
                "due_unpublished": 2,
                "oldest_due_age": 45,
                "publish_processing": 1,
                "stale_publish": 0,
                "stale_execution": 1,
            }
        if "AS terminal_recent_total" in sql:
            return {
                "terminal_recent_total": 9,
                "completed": 7,
                "retry_scheduled": 1,
                "dead_lettered": 1,
                "expired": 0,
            }
        if "AS hook_quarantined" in sql:
            return {
                "hook_pending": 1,
                "hook_processing": 2,
                "hook_stale": 3,
                "hook_failed": 4,
                "hook_quarantined": 0,
            }
        raise AssertionError(f"Unexpected stats query: {sql}")


def test_delivery_stats_apply_queue_and_recent_window_to_ledger():
    db = _DeliveryStatsDB()

    stats = _store(db).delivery_stats("sync", recent_hours=24)

    assert stats["queue"] == "sync"
    assert stats["recent_hours"] == 24
    assert stats["active_total"] == 3
    assert stats["terminal_recent_total"] == 9
    assert stats["due_unpublished"] == 2
    assert stats["stale_leases"] == {"publish": 0, "execution": 1}
    assert stats["hooks"] == {
        "pending": 1,
        "processing": 2,
        "stale": 3,
        "failed": 4,
        "quarantined": 0,
    }
    active_sql, active_params = db.calls[0]
    terminal_sql, terminal_params = db.calls[1]
    hooks_sql, hooks_params = db.calls[2]
    assert "WHERE queue = %s" in active_sql
    assert "created_at >=" not in active_sql
    assert "make_interval" not in active_sql
    assert "status IN ('pending', 'processing')" in active_sql
    assert active_params[-1] == "sync"
    assert "completed_at >= NOW() - make_interval(hours => %s)" in terminal_sql
    assert terminal_params[-2:] == ["sync", 24]
    assert "post_hooks_lease_token IS NULL" in hooks_sql
    assert "post_hooks_lease_expires_at > NOW()" in hooks_sql
    assert "post_hooks_lease_expires_at <= NOW()" in hooks_sql
    assert "post_hooks_last_error IS NOT NULL" in hooks_sql
    assert hooks_params == [
        "sync",
        list(QueueJobDeliveryStore.HOOK_TERMINAL_STATUSES),
    ]


def test_queue_stats_propagates_runtime_failure_instead_of_exit_zero(
    monkeypatch,
):
    module = importlib.import_module("cara.commands.core.QueueStatsCommand")
    command = QueueStatsCommand.__new__(QueueStatsCommand)
    monkeypatch.setattr(
        module,
        "Queue",
        SimpleNamespace(
            driver=lambda *_args, **_kwargs: (_ for _ in ()).throw(
                ConnectionError("database unavailable")
            )
        ),
    )

    with pytest.raises(ConnectionError, match="database unavailable"):
        command._show_stats_once("sync", 24)


class _CreatingJobModel:
    STATUS_PENDING = "pending"

    def __init__(self):
        self.created = None

    @staticmethod
    def generate_public_id():
        return "JOB_TEST"

    def create(self, values):
        self.created = values
        return SimpleNamespace(id=91)


@pytest.mark.parametrize("execution_mode", ["sync", "queued", "scheduler"])
def test_job_tracker_records_explicit_execution_mode_without_mutating_metadata(
    execution_mode,
):
    model = _CreatingJobModel()
    metadata = {"source": "test"}

    job_id = JobTracker(model).create_job_record(
        job_name="ExampleJob",
        job_class="tests.ExampleJob",
        queue="sync",
        execution_mode=execution_mode,
        metadata=metadata,
    )

    assert job_id == 91
    assert model.created["metadata"] == {
        "source": "test",
        "execution_mode": execution_mode,
    }
    assert metadata == {"source": "test"}


def test_job_tracker_rejects_ambiguous_execution_mode():
    with pytest.raises(ValueError, match="execution_mode"):
        JobTracker(_CreatingJobModel()).create_job_record(
            job_name="ExampleJob",
            job_class="tests.ExampleJob",
            queue="sync",
            execution_mode="maybe",
        )


def test_publish_outage_stops_after_one_broker_attempt():
    store = _store(SimpleNamespace(), delivery_claim_batch=100)
    claim_calls = []
    release_calls = []
    row = {
        "job_id": "publish-job-id",
        "publish_attempts": 0,
    }
    store.recover_stale_executions = lambda _limit: {
        "requeued": 0,
        "reconciled": 0,
        "unclaimed": 0,
    }
    store.expire_due = lambda _limit: 0
    untried_row = {"job_id": "never-tried", "publish_attempts": 0}
    unclaimed = []
    store._plan_publish = lambda _limit: [
        ("publish-job-id", "sync"),
        ("never-tried", "sync"),
    ]
    store._reserve_publish = lambda _planned, _limit: (
        claim_calls.append(True)
        or (
            [row, untried_row],
            "publish-token",
        )
    )
    store._verified_envelope = lambda _row: (b"{}", {})
    published = []
    store.driver._publish_registered_envelopes = lambda envelopes, *, capability: (
        published.append(len(envelopes))
        or (_ for _ in ()).throw(ConnectionError("broker unavailable"))
    )
    store._release_publish = lambda *args: release_calls.append(args) or True
    store._unclaim_publish = lambda ids, token: unclaimed.append((ids, token))

    result = store.publish_due()

    assert len(claim_calls) == 1
    # One batch, one broker attempt: the outage is not retried per row.
    assert published == [2]
    assert len(release_calls) == 1
    # The row after the outage was never tried: back to the outbox, no
    # publish attempt counted against it.
    assert unclaimed == [(["never-tried"], "publish-token")]
    assert result["claimed"] == 1
    assert result["retried"] == 1


class _InvalidEnvelopeDB:
    def __init__(self):
        self.row = {
            "job_id": "invalid-job-id",
            "db_job_id": 91,
            "status": "processing",
            "terminal_reason": None,
            "publish_status": "processing",
            "post_hooks_completed_at": None,
            "post_hooks_quarantined_at": None,
            "post_hooks_attempts": 0,
            "post_hooks_last_error": None,
        }
        self.tracker_status = "processing"
        self.statements = []

    @contextmanager
    def transaction(self):
        yield self

    def select_one(self, sql, params=None):
        if sql.startswith("UPDATE queue_job_delivery SET status = %s"):
            self.row.update(
                {
                    "status": params[0],
                    "terminal_reason": params[2],
                    "publish_status": params[3],
                    "post_hooks_quarantined_at": params[5],
                    "post_hooks_last_error": params[6],
                }
            )
            return {"db_job_id": self.row["db_job_id"]}
        if sql.startswith("SELECT status, terminal_reason, post_hooks_completed_at"):
            return dict(self.row)
        raise AssertionError(f"Unexpected SELECT ONE: {sql}")

    def select(self, sql, _params):
        if sql.startswith("SELECT job_id FROM queue_job_delivery"):
            return (
                []
                if self.row["post_hooks_quarantined_at"] is not None
                else [{"job_id": self.row["job_id"]}]
            )
        raise AssertionError(f"Unexpected SELECT: {sql}")

    def statement(self, sql, params):
        self.statements.append((sql, params))
        if sql.startswith("UPDATE job SET status = %s"):
            self.tracker_status = params[0]
            return 1
        raise AssertionError(f"Unexpected STATEMENT: {sql}")


def test_invalid_signed_envelope_quarantines_and_skips_terminal_hooks():
    db = _InvalidEnvelopeDB()
    store = _store(db)

    store._quarantine_publish(
        "invalid-job-id",
        "publish-token",
        "signature mismatch",
    )

    assert db.row["status"] == "dead_lettered"
    assert db.row["publish_status"] == "failed"
    assert db.row["terminal_reason"].startswith("publish_envelope_invalid:")
    assert db.row["post_hooks_quarantined_at"] is not None
    assert db.row["post_hooks_last_error"] == (
        "terminal hooks skipped: signed envelope is invalid"
    )
    assert store.due_terminal_hook_ids() == []
    with pytest.raises(
        QueueException,
        match="Invalid signed envelopes cannot execute terminal hooks",
    ):
        store.retry_quarantined_terminal_hooks(
            "invalid-job-id",
            operator="root:USR_ROOT",
            reason="Verified recovery attempt",
        )
