"""Queue worker runtime collaborator."""

from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import Callable

_logger = logging.getLogger("cara.queue.worker")


class ActiveJobCancellationRegistry:
    """Thread-safe registry of async jobs that can be cancelled on shutdown.

    A queue worker owns one registry and shares it with every consumer slot.
    The main thread never touches a consumer's event loop directly; it asks
    that loop to cancel its registered task with ``call_soon_threadsafe``.
    Synchronous handlers are intentionally absent because Python cannot safely
    interrupt a running thread — the worker's bounded hard-exit path handles
    those by letting the broker redeliver their unacknowledged messages.

    It is also a run's one handle on the worker that owns it: ``stop_worker``
    is that worker's own shutdown request (``request_worker_stop``), and
    ``worker_stopping`` reads whether that worker has stopped taking work, and
    ``single_slot`` whether that worker runs one delivery at a time.
    """

    def __init__(
        self,
        *,
        stop_worker: Callable[[str], None] | None = None,
        worker_stopping: Callable[[], bool] | None = None,
        single_slot: bool = False,
    ) -> None:
        self._lock = threading.Lock()
        self._tasks: dict[int, tuple[asyncio.AbstractEventLoop, asyncio.Task]] = {}
        self._cancellation_requested = False
        self._stop_worker = stop_worker
        self._worker_stopping = worker_stopping
        self._single_slot = bool(single_slot)

    @property
    def single_slot(self) -> bool:
        """Whether the owning worker has one consumer slot: every delivery it
        runs has the process to itself, so none of them needs the
        run-isolation gate (``_IsolatedExecution``)."""
        return self._single_slot

    @property
    def worker_stopping(self) -> bool:
        """Whether the owning worker is shutting down (it takes no new work
        from then on). A delivery still waiting to start leaves its broker
        copy for redelivery instead of starting a run the drain would cut."""
        if self._cancellation_requested:
            return True
        return self._worker_stopping is not None and bool(self._worker_stopping())

    def request_worker_stop(self, reason: str) -> bool:
        """Ask the owning worker for its bounded shutdown; False when none owns
        this registry."""
        if self._stop_worker is None:
            return False
        self._stop_worker(reason)
        return True

    @property
    def cancellation_requested(self) -> bool:
        """Whether the worker has asked its jobs to stop (``cancel_all``).

        What tells a shutdown interruption from a ``CancelledError`` the job
        let escape by itself: only the first is handed back unpenalised.
        """
        return self._cancellation_requested

    def register_current(self) -> int:
        """Register the current asyncio task and return its removal token."""
        loop = asyncio.get_running_loop()
        task = asyncio.current_task()
        if task is None:  # pragma: no cover - asyncio always supplies one here
            raise RuntimeError("No current asyncio task to register")
        token = id(task)
        with self._lock:
            self._tasks[token] = (loop, task)
        return token

    def unregister(self, token: int) -> None:
        with self._lock:
            self._tasks.pop(token, None)

    def cancel_all(self) -> int:
        """Request cancellation on every active job's owning event loop."""
        with self._lock:
            # Before any task is cancelled, so the job thread that sees the
            # resulting CancelledError already reads the request.
            self._cancellation_requested = True
            tasks = list(self._tasks.values())

        requested = 0
        for loop, task in tasks:
            if task.done():
                continue
            try:
                loop.call_soon_threadsafe(task.cancel)
                requested += 1
            except RuntimeError:
                # The consumer completed and closed its loop between the
                # snapshot and this call. Its registry ``finally`` will remove
                # the stale entry; there is nothing left to cancel.
                continue
        return requested
