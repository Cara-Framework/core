"""Delivery registration and publish settlement composed into the store."""

from __future__ import annotations

import hashlib
import uuid
from typing import Any

import pendulum

from cara.exceptions import QueueException
from cara.queues.contracts import UniqueJob
from cara.queues.JobClassResolver import JobClassResolver
from cara.queues.serializers import SignedJsonJobSerializer

from .DeliveryEnvelopeExpired import DeliveryEnvelopeExpired
from .DeliveryEnvelopeMismatch import DeliveryEnvelopeMismatch
from .DeliveryLeaseLost import DeliveryLeaseLost
from .ReplayDelivery import ReplayDelivery
from .UniqueDeliveryConflict import UniqueDeliveryConflict

QueueJobDeliveryStore: type


def _bind_store(store_type: type) -> None:
    global QueueJobDeliveryStore
    QueueJobDeliveryStore = store_type


def _delivery_relay_lane_of(job: Any) -> str | None:
    """The fairness lane ``job`` declares (``Queueable.relay_lane``), if any.

    Asked once per dispatch, inside the dispatch transaction, so a hook that
    reads (a push resolving its task's channel) sees rows the same
    transaction just wrote.
    """
    declare = getattr(job, "relay_lane", None)
    lane = declare() if callable(declare) else None
    return None if lane is None or str(lane) == "" else str(lane)


def _canonical_envelope_and_digest(
    body: bytes | str | dict[str, Any],
) -> tuple[bytes, str]:
    """The envelope's canonical bytes and ledger digest, from ONE parse.

    Registration canonicalized the body and then handed the canonical bytes
    to ``canonical_envelope_sha256``, which parsed and re-serialized them only
    to hash the bytes it was given: a second ``json.loads`` + ``json.dumps``
    of the whole envelope on every dispatch, inside the dispatch transaction.

    ``payload_sha256`` is immutable and re-derived by the worker and the
    relay, so the shortcut is taken only where it is provably the same value:
    wire text (bytes / str) has string keys only, so its canonical form is a
    fixed point of parse-then-canonicalize. The two inputs that are not keep
    the old derivation: a ``dict`` that never crossed the wire may carry
    non-string keys, which ``json.dumps`` orders BEFORE it stringifies them
    (``2`` before ``10``; the re-read text orders ``"10"`` first), and a
    canonical form that outgrew the wire limit (``1E5`` is written back as
    ``100000.0``) must still be refused by the re-parse's size check.
    """
    canonical = SignedJsonJobSerializer.canonical_envelope_bytes(body)
    if (
        isinstance(body, dict)
        or len(canonical) > SignedJsonJobSerializer.MAX_PAYLOAD_BYTES
    ):
        return canonical, SignedJsonJobSerializer.canonical_envelope_sha256(canonical)
    return canonical, hashlib.sha256(canonical).hexdigest()


def _delivery_register(
    self,
    *,
    body: bytes | str | dict[str, Any],
    payload: dict[str, Any],
    envelope: dict[str, Any],
    replay_of: str | None = None,
    replay_requested_by: str | None = None,
    replay_reason: str | None = None,
    db: Any | None = None,
    coalesce_key: str | None = None,
    coalesce_within_seconds: int | None = None,
    coalesce_delay_seconds: int | None = None,
    lane_key: str | None = None,
) -> bool:
    """Insert an immutable delivery row before any broker publication.

    ``lane_key`` is the row's fairness lane inside its tenant
    (``relay_lane_of``: a seller's channel); the relay's claim takes turns
    across a tenant's lanes. ``None`` is the tenant's own lane.

    ``coalesce_key`` (a ``CoalescingJob``) is recorded on the row. With
    ``coalesce_within_seconds`` the dispatch first folds into a PENDING row
    of the same key due no later than that many seconds after this one, and
    raises ``UniqueDeliveryConflict`` naming it; a delayed dispatch passes
    none and only records its key. A dispatch that cannot fold while a row
    of its key RUNS is due ``coalesce_delay_seconds`` later (the debounce):
    only the row's due time moves, the signed envelope's ``not_before`` stays
    at or before it, so the relay publishes it then and the worker accepts it.
    """
    database = db or self._db()
    self._require_ledger_schema(database)
    canonical, digest = _canonical_envelope_and_digest(body)
    job_id = str(payload["job_id"])
    db_job_id = self._bounded_int(
        payload.get("db_job_id"),
        minimum=1,
        maximum=9_223_372_036_854_775_807,
        field="db_job_id",
    )
    tenant_mode, tenant_id = self._tenant_scope(payload)
    unique_key = payload.get("unique_key")
    if unique_key is not None:
        unique_key = self._bounded_text(
            unique_key,
            "unique_key",
            500,
        )
    now = pendulum.now("UTC")
    available_at = pendulum.from_timestamp(
        int(envelope["not_before"]),
        tz="UTC",
    )
    expires_at = pendulum.from_timestamp(
        int(envelope["expires_at"]),
        tz="UTC",
    )
    if coalesce_key is not None:
        if unique_key is not None:
            raise QueueException("A delivery is either unique or coalescing, not both.")
        coalesce_key = self._bounded_text(coalesce_key, "coalesce_key", 500)
        if coalesce_within_seconds is not None:
            _fold_into_waiting_delivery(
                self,
                database,
                tenant_mode,
                tenant_id,
                coalesce_key,
                available_at.add(seconds=max(int(coalesce_within_seconds), 0)),
            )
            available_at = _debounced_due(
                self,
                database,
                tenant_mode,
                tenant_id,
                coalesce_key,
                available_at,
                now,
                int(coalesce_delay_seconds or 0),
            )
    lane_key = "" if lane_key is None else self._bounded_text(lane_key, "lane_key", 128)
    # The row and the relay's wake-up are ONE statement: ``pg_notify`` in
    # the INSERT's transaction is delivered at its commit and dropped at its
    # rollback, and only when a row was actually written (``_relay_wake_sql``).
    insert_sql = (
        "WITH registered AS ("
        f"INSERT INTO {self.table} ("
        "job_id, db_job_id, replay_of, replay_requested_by, replay_reason, "
        "payload_sha256, signed_envelope, "
        "tenant_mode, tenant_id, unique_key, coalesce_key, lane_key, "
        "queue, priority, status, attempts, lease_token, lease_expires_at, "
        "completed_at, terminal_reason, post_hooks_completed_at, "
        "expires_at, available_at, publish_status, "
        "publish_attempts, publish_retry_at, publish_lease_token, "
        "publish_lease_expires_at, published_at, last_publish_error, "
        "created_at, updated_at"
        ") VALUES ("
        "%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, "
        "%s, %s, %s, %s, %s, %s, 0, NULL, NULL, "
        "NULL, NULL, NULL, "
        "%s, %s, %s, 0, %s, NULL, NULL, NULL, NULL, %s, %s"
        ") ON CONFLICT DO NOTHING RETURNING job_id) " + _relay_wake_sql("registered")
    )
    insert_bindings = [
        job_id,
        db_job_id,
        replay_of,
        replay_requested_by,
        replay_reason,
        digest,
        canonical.decode("utf-8"),
        tenant_mode,
        tenant_id,
        unique_key,
        coalesce_key,
        lane_key,
        payload["queue"],
        payload["priority"],
        self.STATUS_PENDING,
        expires_at,
        available_at,
        self.PUBLISH_PENDING,
        available_at,
        now,
        now,
        self.RELAY_CHANNEL,
    ]
    expected = {
        "payload_sha256": digest,
        "db_job_id": db_job_id,
        "replay_of": replay_of,
        "replay_requested_by": replay_requested_by,
        "replay_reason": replay_reason,
        "queue": payload["queue"],
        "priority": payload["priority"],
    }
    for attempt in range(3):
        row = database.select_one(insert_sql, insert_bindings)
        if row is not None:
            return True

        existing = database.select_one(
            f"SELECT job_id, db_job_id, replay_of, replay_requested_by, "
            f"replay_reason, payload_sha256, queue, priority, "
            f"expires_at, available_at FROM {self.table} WHERE job_id = %s",
            [job_id],
        )
        if existing is not None:
            for field, value in expected.items():
                if self._row_value(existing, field) != value:
                    raise QueueException(
                        f"Queue delivery id {job_id} conflicts on immutable {field}."
                    )
            return False

        if unique_key is not None:
            owner = database.select_one(
                f"SELECT job_id FROM {self.table} WHERE tenant_mode = %s "
                "AND tenant_id IS NOT DISTINCT FROM %s AND unique_key = %s "
                "AND status IN (%s, %s) ORDER BY created_at ASC LIMIT 1",
                [
                    tenant_mode,
                    tenant_id,
                    unique_key,
                    self.STATUS_PENDING,
                    self.STATUS_PROCESSING,
                ],
            )
            if owner is not None:
                raise UniqueDeliveryConflict(str(self._row_value(owner, "job_id")))
            if attempt < 2:
                continue
        break
    raise QueueException("Queue delivery ledger insert was not persisted.")


def _fold_into_waiting_delivery(
    self,
    database: Any,
    tenant_mode: str,
    tenant_id: int | None,
    coalesce_key: str,
    due_by: Any,
) -> None:
    """Raise ``UniqueDeliveryConflict`` naming a waiting delivery of
    ``coalesce_key`` due by ``due_by``; return when there is none.

    The advisory lock (released at the dispatch transaction's end) keeps two
    concurrent dispatches of one key from both missing the other's row. A
    row that becomes ``processing`` after this read still starts after it,
    so it reads every change announced before this dispatch.
    """
    database.select_one(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0)) AS locked",
        [f"{self.table}:coalesce:{tenant_mode}:{tenant_id or 0}:{coalesce_key}"],
    )
    owner = database.select_one(
        f"SELECT job_id FROM {self.table} WHERE tenant_mode = %s "
        "AND COALESCE(tenant_id, 0) = %s AND coalesce_key = %s "
        "AND status = %s AND available_at <= %s "
        "ORDER BY available_at ASC LIMIT 1",
        [tenant_mode, int(tenant_id or 0), coalesce_key, self.STATUS_PENDING, due_by],
    )
    if owner is not None:
        raise UniqueDeliveryConflict(str(self._row_value(owner, "job_id")))


def _debounced_due(
    self,
    database: Any,
    tenant_mode: str,
    tenant_id: int | None,
    coalesce_key: str,
    available_at: Any,
    now: Any,
    delay_seconds: int,
) -> Any:
    """The due time of a delivery that could not fold: ``delay_seconds``
    after ``now`` while a delivery of its key runs, else ``available_at``.

    Read under the fold's advisory lock. Only running rows are asked for, a
    handful at any time (``queue_job_delivery_execution_lease_idx`` leads
    with ``status``), so a lone ask pays one indexed probe and no wait.
    """
    if delay_seconds <= 0:
        return available_at
    running = database.select_one(
        f"SELECT 1 AS running FROM {self.table} WHERE status = %s "
        "AND tenant_mode = %s AND COALESCE(tenant_id, 0) = %s "
        "AND coalesce_key = %s LIMIT 1",
        [self.STATUS_PROCESSING, tenant_mode, int(tenant_id or 0), coalesce_key],
    )
    if running is None:
        return available_at
    return max(available_at, now.add(seconds=int(delay_seconds)))


def _relay_wake_sql(written: str) -> str:
    """The SELECT that ends a data-modifying CTE named ``written``: it returns
    the written ``job_id`` and wakes the relay (``RELAY_CHANNEL``, one binding)
    in the SAME statement, so the wake-up costs no round trip of its own.

    ``pg_notify`` inside the writer's transaction is delivered when it commits
    and dropped when it rolls back, so the relay never wakes for a row it
    cannot see yet and never misses one it can; a write that matched nothing
    returns no row and notifies nothing. It ends every write where a row
    becomes due (a dispatch, a replay, a scheduled retry: ``register``) and
    where an execution leaves the broker window (every terminal ``settle``),
    so a freed slot is refilled within a round trip, not a poll interval
    (``QueueRelayCommand``). Identical notifications in one transaction fold
    into one. The relay's poll stays the authority: a lost notification costs
    one interval, never a row.
    """
    return f"SELECT {written}.job_id, pg_notify(%s, '') FROM {written}"


def _delivery_open_relay_listener(self) -> Any:
    """The relay's ``LISTEN`` session on :attr:`RELAY_CHANNEL`."""
    return self._db().listener(self.RELAY_CHANNEL)


def _delivery_replay_from_ledger(
    self,
    source_job_id: str,
    *,
    operator: str,
    reason: str,
) -> str:
    """Create an audited immutable replay without requiring a DLQ copy.

    The replay is one more dispatch to the open-row index: when a delivery of
    the same unique job is already waiting it folds into that row, whose id it
    returns, and the source stays awaiting replay for a later pass.
    """
    try:
        return _open_replay(self, source_job_id, operator=operator, reason=reason)
    except UniqueDeliveryConflict as conflict:
        return conflict.job_id


def _replay_unique_key(self, payload: dict[str, Any]) -> str | None:
    """The ``unique_key`` the worker's read of this job's class needs TODAY.

    The source row may predate the class's current contract, and a replay is
    signed fresh, so the two are reconciled here: copied, the key of a job that
    has since become unique was refused at read by every worker (live,
    2026-11-09, 20 rows of ``PullReceivedFeedbackJob``). A process that cannot
    import the class (the API holds no services jobs) keeps what was signed.
    """
    signed = payload.get("unique_key")
    descriptor = payload["job"]
    try:
        job_class = JobClassResolver.resolve(
            descriptor["module"],
            descriptor["class"],
            allowed_prefixes=self.options.get("allowed_job_prefixes"),
        )
    except QueueException:
        return signed
    if not issubclass(job_class, UniqueJob):
        return None
    if signed is not None:
        return signed
    # The kwargs are what the OLDER contract signed, so today's constructor can
    # refuse them (a required argument added since). That is this row's replay
    # failing, not the operator door's: QueueRetryCommand and the admin route
    # guard each row with ``except QueueException``, and a bare TypeError
    # stopped a bulk retry on the row and 500ed the admin route.
    try:
        return job_class(**descriptor["kwargs"]).unique_id()
    except Exception as exc:
        raise QueueException(
            f"Queue delivery replay cannot rebuild {job_class.__name__} from its "
            f"signed arguments to derive its unique key: {exc}"
        ) from exc


def _open_replay(self, source_job_id: str, *, operator: str, reason: str) -> str:
    """Insert the replay child, or return the one already accepted."""
    actor = self._bounded_text(operator, "operator", 200)
    audit_reason = self._safe_persisted_text(
        self._bounded_text(reason, "reason", 1000),
        maximum=1000,
    )
    database = self._db()
    with database.transaction():
        source = database.select_one(
            f"SELECT job_id, db_job_id, status, payload_sha256, "
            f"signed_envelope, lane_key FROM {self.table} WHERE job_id = %s "
            "FOR UPDATE",
            [source_job_id],
        )
        if source is None:
            raise QueueException("Queue delivery replay source does not exist.")
        source_status = str(self._row_value(source, "status"))
        if source_status not in {
            self.STATUS_DEAD_LETTERED,
            self.STATUS_EXPIRED,
        }:
            raise QueueException(
                "Only dead-lettered or expired ledger deliveries can be replayed."
            )

        existing_row = database.select_one(
            f"SELECT job_id, status, publish_status, expires_at "
            f"FROM {self.table} WHERE replay_of = %s",
            [source_job_id],
        )
        if existing_row is not None:
            existing = ReplayDelivery(
                job_id=str(self._row_value(existing_row, "job_id")),
                status=str(self._row_value(existing_row, "status")),
                publish_status=str(self._row_value(existing_row, "publish_status")),
                expires_at=self._as_datetime(self._row_value(existing_row, "expires_at")),
            )
            if existing.is_accepted():
                return existing.job_id
            raise QueueException(
                f"Replay child {existing.job_id} is terminal "
                f"({existing.status}); replay that child delivery instead."
            )

        source_body = self._envelope_bytes(self._row_value(source, "signed_envelope"))
        source_envelope = SignedJsonJobSerializer.inspect_envelope(
            source_body,
            signing_keys=self.options.get("signing_keys", {}),
            clock_skew_seconds=int(self.options.get("clock_skew_seconds", 30)),
            max_age_seconds=int(
                self.options.get(
                    "envelope_max_age_seconds",
                    SignedJsonJobSerializer.DEFAULT_MAX_AGE_SECONDS,
                )
            ),
            allow_not_before=True,
            allow_expired=True,
        )
        source_payload = source_envelope["payload"]
        source_digest = SignedJsonJobSerializer.canonical_envelope_sha256(source_body)
        if (
            str(source_payload["job_id"]) != str(source_job_id)
            or source_digest != self._row_value(source, "payload_sha256")
            or source_payload.get("db_job_id") != self._row_value(source, "db_job_id")
        ):
            raise DeliveryEnvelopeMismatch(
                "Ledger replay source does not match its signed envelope."
            )

        replay_job_id = str(uuid.uuid4())
        tracker = (
            self.application.make("JobTracker")
            if self.application is not None and self.application.has("JobTracker")
            else None
        )
        if tracker is None or getattr(tracker, "job_model", None) is None:
            raise QueueException("Queue replay requires a persistent JobTracker model.")
        descriptor = source_payload["job"]
        replay_db_job_id = tracker.create_job_record(
            job_name=str(descriptor["class"]),
            job_class=(f"{descriptor['module']}.{descriptor['class']}"),
            queue=str(source_payload["queue"]),
            execution_mode="queued",
            payload=dict(descriptor["kwargs"]),
            metadata={
                "job_id": replay_job_id,
                "driver": "amqp",
                "replay_of": str(source_job_id),
                "replay_requested_by": actor,
            },
        )
        if (
            isinstance(replay_db_job_id, bool)
            or not isinstance(replay_db_job_id, int)
            or replay_db_job_id <= 0
        ):
            raise QueueException(
                "JobTracker did not persist a positive replay db_job_id."
            )
        replay_body = SignedJsonJobSerializer.serialize_replay(
            {**source_payload, "unique_key": _replay_unique_key(self, source_payload)},
            new_job_id=replay_job_id,
            new_db_job_id=replay_db_job_id,
            signing_key_id=self.options.get("signing_key_id", ""),
            signing_keys=self.options.get("signing_keys", {}),
            ttl_seconds=int(
                self.options.get(
                    "envelope_ttl_seconds",
                    SignedJsonJobSerializer.DEFAULT_TTL_SECONDS,
                )
            ),
            max_age_seconds=int(
                self.options.get(
                    "envelope_max_age_seconds",
                    SignedJsonJobSerializer.DEFAULT_MAX_AGE_SECONDS,
                )
            ),
        )
        replay_envelope = SignedJsonJobSerializer.inspect_envelope(
            replay_body,
            signing_keys=self.options.get("signing_keys", {}),
            clock_skew_seconds=int(self.options.get("clock_skew_seconds", 30)),
            max_age_seconds=int(
                self.options.get(
                    "envelope_max_age_seconds",
                    SignedJsonJobSerializer.DEFAULT_MAX_AGE_SECONDS,
                )
            ),
        )
        self.register(
            body=replay_body,
            payload=replay_envelope["payload"],
            envelope=replay_envelope,
            replay_of=str(source_job_id),
            replay_requested_by=actor,
            replay_reason=audit_reason,
            db=database,
            # The replay waits in its source's lane (a seller's channel).
            lane_key=self._row_value(source, "lane_key") or None,
        )
        return replay_job_id


def _delivery_publish_one(self, job_id: str) -> bool | None:
    claimed = self._claim_publish(job_id)
    if claimed is None:
        return None
    row, token = claimed
    try:
        settled = self._publish_claimed(row, token)
    except DeliveryEnvelopeExpired as exc:
        self._expire_publish(job_id, token, str(exc))
        return True
    except DeliveryEnvelopeMismatch as exc:
        self._quarantine_publish(job_id, token, str(exc))
        raise
    except Exception as exc:
        released = self._release_publish(
            job_id,
            token,
            int(self._row_value(row, "publish_attempts") or 0),
            str(exc),
        )
        if not released:
            raise DeliveryLeaseLost(
                f"Queue delivery {job_id} lost its publish retry lease."
            ) from exc
        raise
    return settled


def _delivery_claim_publish(self, job_id: str) -> tuple[Any, str] | None:
    """Lease one publication immediately before its broker I/O."""
    token = uuid.uuid4().hex
    now = pendulum.now("UTC")
    row = self._db().select_one(
        f"UPDATE {self.table} SET publish_status = %s, "
        "publish_lease_token = %s, publish_lease_expires_at = %s, "
        "updated_at = %s WHERE job_id = %s AND status = %s "
        "AND available_at <= %s AND publish_retry_at <= %s "
        "AND expires_at > %s AND (publish_status = %s OR "
        "(publish_status = %s AND (publish_lease_expires_at IS NULL OR "
        "publish_lease_expires_at <= %s))) "
        "RETURNING job_id, db_job_id, payload_sha256, signed_envelope, "
        "tenant_mode, tenant_id, queue, priority, publish_attempts",
        [
            self.PUBLISH_PROCESSING,
            token,
            now.add(seconds=self.publish_lease_seconds),
            now,
            job_id,
            self.STATUS_PENDING,
            now,
            now,
            now,
            self.PUBLISH_PENDING,
            self.PUBLISH_PROCESSING,
            now,
        ],
    )
    if row is None:
        self._expire_job_if_due(job_id, now)
        return None
    return row, token
