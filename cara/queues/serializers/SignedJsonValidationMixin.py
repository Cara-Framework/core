"""Is a signed envelope's content one this worker may run?

Its time window, its payload's shape and whose job it is. Composed by
:class:`SignedJsonJobSerializer`, which has checked the signature by then.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

from cara.exceptions import QueueException
from cara.queues.contracts import UniqueJob

from ._SignedJsonValues import _SignedJsonValues


class SignedJsonValidationMixin:
    """The time window and payload a signed job envelope must hold."""

    MAX_JSON_DEPTH = 32
    _KEY_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
    # A key NAMING a secret is refused; a key ending in ``_id``/``_ids`` is a
    # durable row reference (``api_token_id`` is the ApiToken row, not its
    # plaintext) and passes — the rule's own sentence asks for durable IDs.
    # Live 2026-11-14: the audit actor's ambient ``api_token_id`` made every
    # API-token request that queued a job a 500.
    _FORBIDDEN_PAYLOAD_KEY_PATTERN = re.compile(
        r"(?:^|_)(?:password|passwd|secret|token|access_token|refresh_token|"
        r"api_key|private_key|authorization|cookie|credentials?)(?:$|_(?!ids?$))",
        re.IGNORECASE,
    )
    _PRIORITIES = frozenset({"critical", "high", "default", "low"})
    _PAYLOAD_KEYS = frozenset(
        {
            "_ambient",
            "_otel",
            "_tenant",
            "_tenant_mode",
            "args",
            "attempts",
            "callback",
            "created",
            "db_job_id",
            "dispatched_at",
            "job",
            "job_id",
            "priority",
            "queue",
            "replay_of",
            "timeout_seconds",
            "throttle_attempts",
            "unique_key",
            "version",
        }
    )

    @classmethod
    def _validate_time_window(
        cls,
        envelope: Mapping[str, Any],
        *,
        now: Any | None,
        clock_skew_seconds: int,
        max_age_seconds: int,
        allow_not_before: bool,
        allow_expired: bool,
    ) -> None:
        skew = _SIGNED_JSON_VALUES.bounded_seconds(
            clock_skew_seconds,
            "clock_skew_seconds",
            minimum=0,
            maximum=300,
        )
        current = _SIGNED_JSON_VALUES.epoch(now, default_now=True)
        max_age = _SIGNED_JSON_VALUES.bounded_seconds(
            max_age_seconds,
            "max_age_seconds",
            minimum=300,
        )
        cls._validate_temporal_order(
            envelope,
            max_age_seconds=max_age,
        )
        issued = envelope["issued_at"]
        available = envelope["not_before"]
        expiry = envelope["expires_at"]
        if issued > current + skew:
            raise QueueException("AMQP job envelope was issued in the future.")
        if not allow_not_before and available > current + skew:
            raise QueueException("AMQP job envelope is not yet executable.")
        if not allow_expired and expiry <= current - skew:
            raise QueueException("AMQP job envelope has expired.")

    @classmethod
    def _validate_temporal_order(
        cls,
        envelope: Mapping[str, Any],
        *,
        max_age_seconds: int,
    ) -> None:
        issued = _SIGNED_JSON_VALUES.non_negative_int(
            envelope.get("issued_at"), "issued_at"
        )
        available = _SIGNED_JSON_VALUES.non_negative_int(
            envelope.get("not_before"), "not_before"
        )
        expiry = _SIGNED_JSON_VALUES.non_negative_int(
            envelope.get("expires_at"), "expires_at"
        )
        if issued > available:
            raise QueueException("AMQP job not_before precedes issued_at.")
        if available >= expiry:
            raise QueueException("AMQP job expires_at must follow not_before.")
        if expiry - issued > max_age_seconds:
            raise QueueException("AMQP job envelope exceeds maximum age.")

    @classmethod
    def _validate_verified_payload(cls, payload: dict[str, Any]) -> None:
        if payload.get("version") != cls.VERSION:
            raise QueueException(
                f"Unsupported AMQP job envelope version: {payload.get('version')!r}"
            )
        job = payload.get("job")
        if not isinstance(job, dict) or set(job) != {"module", "class", "kwargs"}:
            raise QueueException("AMQP job descriptor has an invalid shape.")
        if not isinstance(job["module"], str) or not isinstance(job["class"], str):
            raise QueueException("AMQP job descriptor must use string names.")
        if not isinstance(job["kwargs"], dict):
            raise QueueException("AMQP job constructor kwargs must be an object.")
        if not isinstance(payload.get("args"), list):
            raise QueueException("AMQP job args must be an array.")
        if payload.get("callback") != "handle":
            raise QueueException("AMQP job callback must be handle.")
        _SIGNED_JSON_VALUES.bounded_string(payload.get("queue"), "queue", 100)
        _SIGNED_JSON_VALUES.priority(payload.get("priority"))
        _SIGNED_JSON_VALUES.required_string(payload.get("dispatched_at"), "dispatched_at")
        _SIGNED_JSON_VALUES.required_string(payload.get("created"), "created")
        _SIGNED_JSON_VALUES.non_negative_int(payload.get("attempts"), "attempts")
        _SIGNED_JSON_VALUES.non_negative_int(
            payload.get("throttle_attempts"),
            "throttle_attempts",
        )
        _SIGNED_JSON_VALUES.required_positive_int(payload.get("db_job_id"), "db_job_id")
        _SIGNED_JSON_VALUES.required_positive_int(
            payload.get("timeout_seconds"),
            "timeout_seconds",
        )
        tenant_id = _SIGNED_JSON_VALUES.optional_positive_int(
            payload.get("_tenant"), "_tenant"
        )
        tenant_mode = _SIGNED_JSON_VALUES.required_string(
            payload.get("_tenant_mode"), "_tenant_mode"
        )
        if tenant_mode == "tenant":
            if tenant_id is None:
                raise QueueException("Tenant AMQP jobs require a signed tenant id.")
        elif tenant_mode == "central":
            if tenant_id is not None:
                raise QueueException("Central AMQP jobs cannot carry a tenant id.")
        else:
            raise QueueException("AMQP job tenant mode must be tenant or central.")
        _SIGNED_JSON_VALUES.required_uuid(payload.get("job_id"), "job_id")
        _SIGNED_JSON_VALUES.optional_uuid(payload.get("replay_of"), "replay_of")
        if payload.get("unique_key") is not None:
            _SIGNED_JSON_VALUES.bounded_string(
                payload.get("unique_key"),
                "unique_key",
                500,
            )
        _SIGNED_JSON_VALUES.json_value(job["kwargs"], path="job.kwargs")
        _SIGNED_JSON_VALUES.json_value(payload["args"], path="args")
        _SIGNED_JSON_VALUES.json_value(payload.get("_otel"), path="_otel")

    @staticmethod
    def _validate_job_tenancy(job_class: type, payload: Mapping[str, Any]) -> None:
        is_central_job = bool(getattr(job_class, "central_job", False))
        unique_key = payload.get("unique_key")
        if issubclass(job_class, UniqueJob):
            if unique_key is None:
                raise QueueException(
                    f"Unique job {job_class.__name__} requires a signed unique key."
                )
        elif unique_key is not None:
            raise QueueException(
                f"Non-unique job {job_class.__name__} cannot carry a unique key."
            )
        mode = payload.get("_tenant_mode")
        if is_central_job and mode != "central":
            raise QueueException(
                f"Central job {job_class.__name__} requires signed central mode."
            )
        if not is_central_job and mode != "tenant":
            raise QueueException(
                f"Ordinary job {job_class.__name__} requires signed tenant mode."
            )


_SIGNED_JSON_VALUES = _SignedJsonValues(
    key_id_pattern=SignedJsonValidationMixin._KEY_ID_PATTERN,
    forbidden_key_pattern=SignedJsonValidationMixin._FORBIDDEN_PAYLOAD_KEY_PATTERN,
    priorities=SignedJsonValidationMixin._PRIORITIES,
    max_json_depth=SignedJsonValidationMixin.MAX_JSON_DEPTH,
)
