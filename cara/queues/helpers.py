"""Dispatch helper for queue-side callers.

``safe_dispatch`` hands one job to ``Bus.dispatch`` exactly once. In async
mode that call writes the job's delivery row to the PostgreSQL outbox; the
relay owns every later attempt to reach the broker, so this helper never
retries. A retry here could not tell an ambiguous commit (the COMMIT reached
the server, the reply did not) from a failed one, and minted a second
delivery of the same job under a new delivery id.

Generic, domain-free — apps bind their own jobs and routing keys.
"""

from __future__ import annotations

from typing import Any

from cara.context import ExecutionContext
from cara.facades import Log
from cara.queues.Bus import Bus


async def safe_dispatch(
    job: Any,
    routing_key: str | None = None,
    delay: float | None = None,
    max_retries: int = 3,
) -> bool:
    """Dispatch a job once and let a failure reach the caller.

    Args:
        job: The job instance to dispatch (any ``ShouldQueue``).
        routing_key: Optional topic-exchange routing key.
        delay: Optional delay in seconds before the worker picks the job.
        max_retries: Accepted for callers written against the former retry
            loop; it has no effect. Redelivery belongs to the outbox and its
            relay, and a caller-side retry of the outbox write duplicated
            the job.

    Returns:
        ``True`` once the job is dispatched.

    Raises:
        Exception: The dispatch error, unchanged. The caller decides whether
            to swallow (best-effort dispatch) or propagate (retryable job).
    """
    del max_retries
    kwargs: dict = {}
    if routing_key:
        kwargs["routing_key"] = routing_key
    if delay:
        kwargs["delay"] = delay

    # In sync mode ``Bus.dispatch`` IS the execution, not a publish; in async
    # mode it is the outbox write. Neither may run twice for one call.
    if ExecutionContext.is_sync():
        await Bus.dispatch(job, **kwargs)
        return True

    try:
        await Bus.dispatch(job, **kwargs)
    except Exception as exc:
        Log.error(
            "Failed to dispatch %s: %s",
            job.__class__.__name__,
            exc,
            exc_info=True,
        )
        raise
    return True


__all__ = ["safe_dispatch"]
