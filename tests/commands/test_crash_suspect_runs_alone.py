"""A crash suspect runs with nothing beside it in its worker process.

A worker process runs one delivery per consumer slot and dies as a whole: an
OOM kill names no culprit. Charging that death to every run in the process
dead-lettered innocent jobs after three unlucky neighbours. The ledger now
charges a shared death to nobody and answers ``isolate`` for the row; the
worker then runs it holding the process's ``RunIsolationGate`` exclusive, so
its next death can only be its own.
"""

from __future__ import annotations

import importlib
import threading

import pytest

from cara.commands.core.ActiveJobCancellationRegistry import (
    ActiveJobCancellationRegistry,
)
from cara.commands.core.DeliverySettlementError import DeliverySettlementError
from cara.commands.core.RunIsolationGate import RunIsolationGate

_ISOLATED = importlib.import_module("cara.commands.core._IsolatedExecution")
_EXECUTION = importlib.import_module("cara.commands.core._JobExecution")
_GATE = importlib.import_module("cara.commands.core.RunIsolationGate")


def _never() -> bool:
    return False


@pytest.fixture
def gate(monkeypatch):
    fresh = RunIsolationGate()
    monkeypatch.setattr(RunIsolationGate, "_process_gate", fresh)
    monkeypatch.setattr(_GATE, "_WAIT_POLL_SECONDS", 0.01)
    return fresh


# ── the gate ─────────────────────────────────────────────────────────────
def test_the_process_has_one_gate(gate):
    assert RunIsolationGate.of_process() is gate
    assert RunIsolationGate.of_process() is gate


def test_ordinary_runs_enter_beside_each_other(gate):
    assert gate.enter_shared(_never)
    assert gate.enter_shared(_never)
    gate.leave_shared()
    gate.leave_shared()


def test_a_suspect_waits_for_the_runs_in_flight_and_then_runs_alone(gate):
    assert gate.enter_shared(_never)
    entered = threading.Event()

    def suspect() -> None:
        assert gate.enter_exclusive(_never)
        entered.set()

    thread = threading.Thread(target=suspect, daemon=True)
    thread.start()

    assert not entered.wait(0.1)
    gate.leave_shared()
    assert entered.wait(5)
    thread.join(5)

    # Nothing starts beside it while it runs.
    assert gate.enter_shared(lambda: True) is False
    gate.leave_exclusive()
    assert gate.enter_shared(_never)
    gate.leave_shared()


def test_a_waiting_suspect_holds_new_runs_back(gate):
    # Writer preference: a busy pool cannot starve the suspect.
    assert gate.enter_shared(_never)
    waiting = threading.Event()
    release = threading.Event()

    def abandoned() -> bool:
        waiting.set()
        return release.is_set()

    outcome: list[bool] = []
    thread = threading.Thread(
        target=lambda: outcome.append(gate.enter_exclusive(abandoned)), daemon=True
    )
    thread.start()
    assert waiting.wait(5)

    assert gate.enter_shared(lambda: True) is False

    # The suspect gives up (the worker is stopping): ordinary runs go on.
    release.set()
    thread.join(5)
    assert outcome == [False]
    assert gate.enter_shared(_never)
    gate.leave_shared()
    gate.leave_shared()


# ── the worker's door ────────────────────────────────────────────────────
def _passes(monkeypatch, outcomes):
    calls: list[dict] = []

    def process(channel, method_frame, body, **options):
        calls.append(options)
        return outcomes[len(calls) - 1]

    monkeypatch.setattr(_EXECUTION, "_process_message", process)
    return calls


def test_an_ordinary_delivery_is_processed_once_beside_the_others(gate, monkeypatch):
    calls = _passes(monkeypatch, [True])

    assert _ISOLATED._process_message(None, None, b"{}", queue_name="sync") is True

    assert [call.get("isolated", False) for call in calls] == [False]
    assert (gate._shared, gate._exclusive) == (0, False)


def test_a_suspect_is_processed_again_holding_the_gate_alone(gate, monkeypatch):
    held: list[tuple[int, bool]] = []

    def process(channel, method_frame, body, **options):
        held.append((gate._shared, gate._exclusive))
        return True if options.get("isolated") else _EXECUTION._RUN_ALONE

    monkeypatch.setattr(_EXECUTION, "_process_message", process)

    assert _ISOLATED._process_message(None, None, b"{}", queue_name="sync") is True

    assert held == [(1, False), (0, True)]
    assert (gate._shared, gate._exclusive) == (0, False)


def test_the_gate_is_left_when_the_isolated_run_raises(gate, monkeypatch):
    def process(channel, method_frame, body, **options):
        if options.get("isolated"):
            raise RuntimeError("settlement failed")
        return _EXECUTION._RUN_ALONE

    monkeypatch.setattr(_EXECUTION, "_process_message", process)

    with pytest.raises(RuntimeError):
        _ISOLATED._process_message(None, None, b"{}", queue_name="sync")

    assert (gate._shared, gate._exclusive) == (0, False)


def test_a_stopping_worker_leaves_a_waiting_suspect_for_redelivery(gate, monkeypatch):
    calls = _passes(monkeypatch, [_EXECUTION._RUN_ALONE])
    registry = ActiveJobCancellationRegistry(worker_stopping=lambda: True)
    # Another slot's run is still in flight, so the suspect has to wait.
    assert gate.enter_shared(_never)

    outcome = _ISOLATED._process_message(
        None, None, b"{}", queue_name="sync", cancellation_registry=registry
    )

    # Not acknowledged, never claimed: the broker returns it.
    assert outcome is False
    assert len(calls) == 1
    gate.leave_shared()


def test_an_isolated_run_asked_to_isolate_again_is_an_error(gate, monkeypatch):
    _passes(monkeypatch, [_EXECUTION._RUN_ALONE, _EXECUTION._RUN_ALONE])

    with pytest.raises(DeliverySettlementError):
        _ISOLATED._process_message(None, None, b"{}", queue_name="sync")

    assert (gate._shared, gate._exclusive) == (0, False)


# ── a worker with one slot is isolated as it is ──────────────────────────
class _UntouchableGate:
    """Any use of the gate fails the test."""

    def __getattr__(self, name):
        raise AssertionError(f"a single-slot worker used the gate ({name})")


def test_a_single_slot_worker_claims_isolated_and_never_uses_the_gate(monkeypatch):
    monkeypatch.setattr(RunIsolationGate, "_process_gate", _UntouchableGate())
    calls = _passes(monkeypatch, [True])
    registry = ActiveJobCancellationRegistry(single_slot=True)

    outcome = _ISOLATED._process_message(
        None, None, b"{}", queue_name="connector.shopify", cancellation_registry=registry
    )

    # One pass, claimed as isolated: a suspect is leased on the spot and no
    # other slot exists to hold back.
    assert outcome is True
    assert [call.get("isolated") for call in calls] == [True]


def test_a_single_slot_worker_told_to_isolate_is_an_error(monkeypatch):
    monkeypatch.setattr(RunIsolationGate, "_process_gate", _UntouchableGate())
    _passes(monkeypatch, [_EXECUTION._RUN_ALONE])
    registry = ActiveJobCancellationRegistry(single_slot=True)

    with pytest.raises(DeliverySettlementError):
        _ISOLATED._process_message(
            None, None, b"{}", queue_name="bulk", cancellation_registry=registry
        )


def test_a_worker_with_several_slots_is_not_single_slot():
    assert ActiveJobCancellationRegistry().single_slot is False
    assert ActiveJobCancellationRegistry(single_slot=True).single_slot is True


# ── the held intake is visible while it is held ──────────────────────────
class _Gauge:
    def __init__(self) -> None:
        self.value = 0

    def inc(self) -> None:
        self.value += 1

    def dec(self) -> None:
        self.value -= 1


class _Histogram:
    def __init__(self) -> None:
        self.observed: list[tuple[str, str]] = []

    def labels(self, **labels):
        self._labels = labels
        return self

    def observe(self, seconds: float) -> None:
        assert seconds >= 0
        self.observed.append((self._labels["queue"], self._labels["phase"]))


class _Metrics:
    def __init__(self) -> None:
        self.queue_isolation_holding = _Gauge()
        self.queue_isolation_seconds = _Histogram()


def test_a_suspect_shows_as_holding_the_intake_while_it_waits_and_runs(gate, monkeypatch):
    metrics = _Metrics()
    monkeypatch.setattr(_ISOLATED, "MetricsBase", metrics)
    during: list[int] = []

    def process(channel, method_frame, body, **options):
        during.append(metrics.queue_isolation_holding.value)
        return True if options.get("isolated") else _EXECUTION._RUN_ALONE

    monkeypatch.setattr(_EXECUTION, "_process_message", process)

    assert _ISOLATED._process_message(None, None, b"{}", queue_name="sync") is True

    # 0 on the ordinary pass, 1 through the isolated run, 0 once it is over.
    assert during == [0, 1]
    assert metrics.queue_isolation_holding.value == 0
    assert metrics.queue_isolation_seconds.observed == [
        ("sync", "wait"),
        ("sync", "run"),
    ]


def test_an_ordinary_delivery_holds_nothing(gate, monkeypatch):
    metrics = _Metrics()
    monkeypatch.setattr(_ISOLATED, "MetricsBase", metrics)
    _passes(monkeypatch, [True])

    _ISOLATED._process_message(None, None, b"{}", queue_name="sync")

    assert metrics.queue_isolation_holding.value == 0
    assert metrics.queue_isolation_seconds.observed == []


def test_an_abandoned_wait_is_measured_and_released(gate, monkeypatch):
    metrics = _Metrics()
    monkeypatch.setattr(_ISOLATED, "MetricsBase", metrics)
    _passes(monkeypatch, [_EXECUTION._RUN_ALONE])
    registry = ActiveJobCancellationRegistry(worker_stopping=lambda: True)
    assert gate.enter_shared(_never)

    assert (
        _ISOLATED._process_message(
            None, None, b"{}", queue_name="orders", cancellation_registry=registry
        )
        is False
    )

    assert metrics.queue_isolation_holding.value == 0
    assert metrics.queue_isolation_seconds.observed == [("orders", "wait")]
    gate.leave_shared()


def test_a_broken_metrics_backend_never_decides_a_delivery(gate, monkeypatch):
    class _Broken:
        def __getattr__(self, name):
            raise RuntimeError("metrics backend is down")

    monkeypatch.setattr(_ISOLATED, "MetricsBase", _Broken())
    _passes(monkeypatch, [_EXECUTION._RUN_ALONE, True])

    assert _ISOLATED._process_message(None, None, b"{}", queue_name="sync") is True
    assert (gate._shared, gate._exclusive) == (0, False)


@pytest.mark.parametrize(("slots", "single"), [(1, True), (2, False)])
def test_the_worker_declares_whether_it_has_one_slot(monkeypatch, slots, single):
    from types import SimpleNamespace

    from cara.commands.core.QueueWorkCommand import QueueWorkCommand

    runtime = importlib.import_module("cara.commands.core._QueueWorkRuntime")
    monkeypatch.setattr(
        runtime,
        "AMQPConnectionManager",
        lambda _config, _driver: SimpleNamespace(close=lambda: None),
    )
    monkeypatch.setattr(
        runtime,
        "Queue",
        SimpleNamespace(
            driver=lambda *_a, **_k: SimpleNamespace(
                _connection_parameters=lambda _options: None,
                verify_runtime_health=lambda *_a, **_k: None,
            )
        ),
    )
    command = QueueWorkCommand.__new__(QueueWorkCommand)
    command.console = SimpleNamespace(print=lambda *_a, **_k: None)
    command.shutdown_requested = False
    command.jobs_processed = command.jobs_failed = 0
    command._concurrency = slots
    command._shutdown_signal = None
    command._shutdown_drain_seconds = lambda: 1.0
    command._shutdown_cancel_seconds = lambda: 1.0
    command._shutdown_worker_resources = lambda: True
    command._check_memory_usage = lambda: True
    command._should_stop = lambda _config: True
    command._show_worker_startup_info = lambda *_a, **_k: None

    def _stream(**_kwargs) -> None:
        command.shutdown_requested = True

    command._consume_queue_stream = _stream
    command._run_worker({"queue_names": ["sync"], "driver_name": "amqp", "timeout": 1})

    assert command._active_job_cancellations.single_slot is single


def test_the_isolation_metrics_exist_on_the_framework_registry():
    from cara.observability import MetricsBase

    assert MetricsBase.queue_isolation_holding is not None
    assert MetricsBase.queue_isolation_seconds._labelnames == ("queue", "phase")
