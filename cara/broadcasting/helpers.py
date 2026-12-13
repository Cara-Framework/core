"""
Broadcasting helpers — Laravel-style ``broadcast()`` shortcuts.

Cara is async-first; the canonical helpers are the ``*_async``
variants. The synchronous wrappers exist for the rare caller (a
sync queue handler, a script) that must dispatch a broadcast from a
purely synchronous context — they do the right thing in either
context but are NEVER the preferred API. Code running inside an
event loop should always use the ``_async`` versions.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import sys
import threading
from collections.abc import Awaitable, Sequence
from typing import Any

import cara.facades as facades
from cara.broadcasting.Channel import Channel
from cara.broadcasting.contracts import ShouldBroadcast


# ---------------------------------------------------------------------
# Async — preferred API.
# ---------------------------------------------------------------------
async def broadcast_async(
    channels: Channel | Sequence[Channel],
    event: str = "message",
    data: dict[str, Any] | None = None,
    *,
    except_socket_id: str | None = None,
) -> None:
    """Fan out an ad-hoc event to one or more channels.

    Use ``broadcast_event_async`` instead for any event with a stable
    payload shape — the event class keeps the wire contract close to
    its data.
    """
    await facades.Broadcast.broadcast(
        channels, event, data or {}, except_socket_id=except_socket_id
    )


async def broadcast_event_async(event: ShouldBroadcast) -> None:
    """Dispatch a ``ShouldBroadcast`` event."""
    await facades.Broadcast.broadcast_event(event)


async def broadcast_to_user_async(
    user_id: str,
    event: str = "message",
    data: dict[str, Any] | None = None,
    *,
    except_socket_id: str | None = None,
) -> None:
    """Push an event to every (cross-process) connection of a user."""
    await facades.Broadcast.broadcast_to_user(
        user_id, event, data or {}, except_socket_id=except_socket_id
    )


# ---------------------------------------------------------------------
# Sync — only for the rare caller in a non-async context. Each helper
# routes to the async implementation. A sync caller with no loop in its
# thread runs it to completion in a fresh loop (the loop is NOT closed
# afterwards — closing tears down per-loop Redis pools that other
# callers in this thread may still be using). A sync caller ON a running
# loop is holding that loop: the frame goes to the process's publishing
# loop (``_run_or_schedule``), never onto the loop it is blocking.
# ---------------------------------------------------------------------
# Strong refs to fire-and-forget broadcast tasks scheduled from a sync
# entry-point inside a running loop. ``asyncio`` only weakly references
# tasks, so without an extra strong ref a broadcast Task whose caller
# discarded the return value can be GC'd mid-flight and the real-time
# message simply vanishes. The done-callback also surfaces (rather than
# swallows) any exception. Mirrors ``cara.events.Event._track``.
_pending_broadcast_tasks: set[asyncio.Task] = set()

#: ``cara.events.Event``'s fire-and-forget listeners, held here so that the
#: drain below does not have to import the event layer.
pending_listener_tasks: set[asyncio.Task] = set()

#: How long the owner of an ending loop waits for detached work. Publishing is
#: milliseconds; this only runs out when Redis is slow, and a slow Redis costs
#: the job this much and no more.
DETACHED_DRAIN_SECONDS = 2.0


def _handle_broadcast_task_exception(task: asyncio.Task) -> None:
    try:
        task.result()
    except asyncio.CancelledError:
        # Only an ending loop cancels a broadcast, and an owner that drained
        # has already reported it (``drain_detached_tasks``).
        _report_abandoned(1, "cara.broadcasting")
    except Exception as e:
        try:
            facades.Log.error(
                "Fire-and-forget broadcast failed with exception: %s: %s",
                e.__class__.__name__,
                e,
                category="cara.broadcasting",
                exc_info=True,
            )
        except Exception:
            print(
                f"[cara.broadcasting] broadcast task raised {e.__class__.__name__}: {e}",
                file=sys.stderr,
            )


#: The loop this process's WebSockets live on, once one has connected
#: (``ConnectionManager.add_connection`` binds it). A socket's transport and
#: its send lock belong to that loop alone.
_socket_loop: asyncio.AbstractEventLoop | None = None


def bind_socket_loop(loop: asyncio.AbstractEventLoop) -> None:
    """Record the loop the process's WebSocket connections run on."""
    global _socket_loop
    _socket_loop = loop


#: The process's own publishing loop, on its own thread, for a process whose
#: sockets have no loop yet (a queue worker, a CLI command): started by the
#: first frame that needs it (``_publishing_loop``).
_publish_loop: asyncio.AbstractEventLoop | None = None
_publish_loop_lock = threading.Lock()

#: Frames handed to another loop, with the loop that handed each over: the
#: owner of an ending loop waits for its own (``drain_detached_tasks``).
_handed_off: dict[concurrent.futures.Future, asyncio.AbstractEventLoop | None] = {}
_handed_off_lock = threading.Lock()


def _publishing_loop() -> asyncio.AbstractEventLoop:
    """The process's publishing loop, started on first use."""
    global _publish_loop
    with _publish_loop_lock:
        loop = _publish_loop
        if loop is None or loop.is_closed():
            loop = asyncio.new_event_loop()
            threading.Thread(
                target=loop.run_forever, name="cara-broadcast-loop", daemon=True
            ).start()
            _publish_loop = loop
        return loop


def _report_abandoned(count: int, category: str) -> None:
    """Say out loud that detached work died with its event loop."""
    try:
        facades.Log.warning(
            "%s detached task(s) abandoned before they finished: their event loop ended",
            count,
            category=category,
        )
    except Exception:
        print(f"[{category}] {count} detached task(s) abandoned", file=sys.stderr)


async def drain_detached_tasks(timeout: float = DETACHED_DRAIN_SECONDS) -> None:
    """Give this loop's detached broadcasts and listeners a bounded moment.

    For the OWNER of a loop that is about to end, only: ``asyncio.run``
    cancels whatever is left when its coroutine returns, so a job that
    returned at once published nothing (live, 2026-11-09: 0 ``order.updated``,
    0 ``sent`` in 35 minutes). Its sync code's frames go to the publishing
    loop, which goes on — but the process may not (a CLI command exits), so
    those this loop handed over are waited for too. What outlasts ``timeout``
    is cancelled and counted once.
    """

    def _still_running(loop: asyncio.AbstractEventLoop) -> set[asyncio.Task]:
        # Snapshot first: other threads' loops add to these sets concurrently.
        tracked = [*pending_listener_tasks, *_pending_broadcast_tasks]
        return {t for t in tracked if t.get_loop() is loop and not t.done()}

    def _handed_over(loop: asyncio.AbstractEventLoop) -> set[concurrent.futures.Future]:
        # The frames this loop's sync code handed to the publishing loop: that
        # loop goes on, but this process may not (a CLI command exits).
        with _handed_off_lock:
            return {f for f, origin in _handed_off.items() if origin is loop}

    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    # A listener can broadcast as it finishes, so look again after each wait.
    while (
        waits := {
            *_still_running(loop),
            *(asyncio.wrap_future(f) for f in _handed_over(loop)),
        }
    ) and (left := deadline - loop.time()) > 0:
        await asyncio.wait(waits, timeout=left, return_when=asyncio.ALL_COMPLETED)
    pending, handed = _still_running(loop), _handed_over(loop)
    if not pending and not handed:
        return
    for task in pending:
        task.remove_done_callback(_handle_broadcast_task_exception)
        task.cancel()
    for future in handed:
        future.cancel()
    _report_abandoned(len(pending) + len(handed), "cara.broadcasting")


async def drained(awaitable: Awaitable[Any]) -> Any:
    """Await ``awaitable``, then drain: wrap the main coroutine of a job's loop.

    ``asyncio.run(drained(job()))``. It wraps the loop's OWNER rather than a
    job pipeline because the pipeline also runs nested, inline inside another
    job or a request, where the loop goes on and a wait per inline job would
    multiply on a slow Redis.
    """
    try:
        return await awaitable
    finally:
        await drain_detached_tasks()


def _handle_broadcast_future_exception(future: Any) -> None:
    if future.cancelled():
        # Only an ending loop's drain cancels a hand-off, and it has already
        # counted it (``drain_detached_tasks``).
        return
    try:
        future.result()
    except Exception as e:  # noqa: BLE001 — surfaced, never swallowed
        try:
            facades.Log.error(
                "Handed-off broadcast failed with exception: %s: %s",
                e.__class__.__name__,
                e,
                category="cara.broadcasting",
            )
        except Exception:
            print(
                f"[cara.broadcasting] handed-off broadcast raised {e.__class__.__name__}: {e}",
                file=sys.stderr,
            )


def _socket_loop_for(current: asyncio.AbstractEventLoop | None):
    """The socket loop, when a broadcast must be handed to it from elsewhere."""
    home = _socket_loop
    if home is None or home is current or home.is_closed() or not home.is_running():
        return None
    return home


def _hand_off(
    coro: Awaitable[None],
    home: asyncio.AbstractEventLoop,
    origin: asyncio.AbstractEventLoop | None,
) -> None:
    """Run ``coro`` on ``home``, remembered for ``origin``'s drain."""
    future = asyncio.run_coroutine_threadsafe(coro, home)  # type: ignore[arg-type]
    with _handed_off_lock:
        _handed_off[future] = origin

    def _settled(done: concurrent.futures.Future) -> None:
        with _handed_off_lock:
            _handed_off.pop(done, None)

    future.add_done_callback(_settled)
    future.add_done_callback(_handle_broadcast_future_exception)


def _run_or_schedule(coro: Awaitable[None]) -> asyncio.Task | None:
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    # A SYNC CALLER OFF THE SOCKET LOOP HANDS THE BROADCAST TO IT. The usual
    # caller is a request's repository code inside ``run_in_thread``: running
    # the fan-out on a fresh loop in that thread wrote to sockets whose
    # transport and send lock belong to the server's loop — unsafe always,
    # and under contention a hard ``Lock ... is bound to a different event
    # loop`` that silently dropped every frame to a busy subscriber (support
    # stress run, 2026-10-29: the operator socket lost all 4,000 customer
    # lines). Handed off, it runs where the sockets live, in call order.
    home = _socket_loop_for(loop)
    if home is not None:
        _hand_off(coro, home, loop)
        return None
    if loop is None:
        # No running loop in this thread and no socket loop → block-and-run.
        return asyncio.run(coro)  # type: ignore[func-returns-value]
    if loop is not _socket_loop:
        # A SYNC CALLER ON A RUNNING LOOP IS HOLDING IT: a task scheduled
        # there runs only at the caller's next await. A queue job's sync body
        # is one long call on its job's loop, so every frame it sent waited
        # for the job to end — a 28-second listing import said "started" as
        # it finished, and its catalog filled at once (demo film,
        # 2026-12-13). The process's publishing loop sends it now, in call
        # order; the job loop's drain still waits for it before the loop ends.
        _hand_off(coro, _publishing_loop(), loop)
        return None
    # On the socket loop itself → schedule: local delivery must run where the
    # sockets live. Caller may await the returned task; if they discard it,
    # the strong ref + done-callback keep it alive and log any failure
    # instead of letting it vanish or swallow the exception.
    task = loop.create_task(coro)
    _pending_broadcast_tasks.add(task)
    task.add_done_callback(_pending_broadcast_tasks.discard)
    task.add_done_callback(_handle_broadcast_task_exception)
    return task


def broadcast(
    channels: Channel | Sequence[Channel],
    event: str = "message",
    data: dict[str, Any] | None = None,
    *,
    except_socket_id: str | None = None,
) -> asyncio.Task | None:
    """Sync entry-point — async callers should prefer ``broadcast_async``.

    Returns the scheduled ``asyncio.Task`` when invoked inside a
    running loop (caller may await), or ``None`` when invoked from a
    fully synchronous context.
    """
    return _run_or_schedule(
        broadcast_async(channels, event, data, except_socket_id=except_socket_id)
    )


def broadcast_event(event: ShouldBroadcast) -> asyncio.Task | None:
    """Sync entry-point — async callers should prefer
    ``broadcast_event_async``."""
    return _run_or_schedule(broadcast_event_async(event))


__all__ = [
    "broadcast",
    "broadcast_async",
    "broadcast_event",
    "broadcast_event_async",
    "broadcast_to_user_async",
    "drain_detached_tasks",
    "drained",
    "pending_listener_tasks",
]
