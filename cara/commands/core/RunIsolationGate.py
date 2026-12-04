"""Queue worker runtime collaborator."""

from __future__ import annotations

import threading
from collections.abc import Callable

#: How often a waiter looks at ``abandoned`` (the worker stopping).
_WAIT_POLL_SECONDS = 0.25


class RunIsolationGate:
    """Lets one delivery run with nothing beside it in this process.

    A worker process runs one delivery per consumer slot, all sharing the
    process's memory and fate: when the kernel kills it, nothing says which
    run was the cause. A delivery whose previous execution ended that way (a
    crash suspect, ``QueueJobDeliveryStore.claim_execution`` answering
    ``isolate``) is therefore run ALONE: every ordinary delivery holds the
    gate shared for its whole processing, the suspect holds it exclusive, so
    a death during its run has one possible cause and is charged to it.

    Writer preference: once a suspect waits, no new shared holder enters, so
    a busy pool cannot starve it; the slots that wait behind it keep their
    broker delivery unacknowledged and unclaimed, which costs them nothing
    but the wait. The wait is bounded by the runs already in flight (each
    ends by its own timeout) and gives up when ``abandoned`` says the worker
    is stopping. Until the suspect's run ends the process takes no other
    delivery: ``_IsolatedExecution`` states that cost, why it is paid here,
    and the metrics that show it.

    Only a worker with several consumer slots uses the gate; a single-slot
    worker is isolated as it is.

    One gate per process (:meth:`of_process`): the unit a death takes down.
    """

    _process_gate: RunIsolationGate | None = None
    _process_gate_lock = threading.Lock()

    def __init__(self) -> None:
        self._state = threading.Condition()
        self._shared = 0
        self._exclusive = False
        self._exclusive_waiting = 0

    @classmethod
    def of_process(cls) -> RunIsolationGate:
        with cls._process_gate_lock:
            if cls._process_gate is None:
                cls._process_gate = cls()
            return cls._process_gate

    def enter_shared(self, abandoned: Callable[[], bool]) -> bool:
        """Enter beside other ordinary runs; False when the wait was abandoned."""
        with self._state:
            while self._exclusive or self._exclusive_waiting:
                if abandoned():
                    return False
                self._state.wait(_WAIT_POLL_SECONDS)
            self._shared += 1
            return True

    def leave_shared(self) -> None:
        with self._state:
            self._shared -= 1
            self._state.notify_all()

    def enter_exclusive(self, abandoned: Callable[[], bool]) -> bool:
        """Enter alone, once every run in flight has left; False when abandoned."""
        with self._state:
            self._exclusive_waiting += 1
            try:
                while self._exclusive or self._shared:
                    if abandoned():
                        return False
                    self._state.wait(_WAIT_POLL_SECONDS)
                self._exclusive = True
                return True
            finally:
                self._exclusive_waiting -= 1
                # A waiter that gave up may have been the last thing holding
                # shared entrants back.
                self._state.notify_all()

    def leave_exclusive(self) -> None:
        with self._state:
            self._exclusive = False
            self._state.notify_all()
