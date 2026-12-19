"""``dev:reset``: a failed step stops the reset; workers and queues are the app's.

Found 2026-12-19 (cold hunt, cara-schema-tooling-1-04/05/06).

* With RabbitMQ down, ``dev:reset --db --yes`` warned, reported "queues
  purged", then TRUNCATEd the delivery ledger and the head tables (RESTART
  IDENTITY) and exited 0: the old messages later ran against new rows that
  reuse the old ids. A failed raw Redis flush was reported the same way, and
  the dead-letter queue was never purged.
* ``--kill-workers`` ran ``pkill -f queue:work`` / ``schedule:work``: every
  process of the user on the machine (other worktrees, the other product),
  while ``queue:relay`` and ``queue:hooks`` kept running.
* ``--dlx`` deleted every canonical queue "so the next publisher
  re-declares" them; nothing at runtime declares a queue non-passively.

These run the base class's real step code; only the broker and the cache
store are stand-ins (no RabbitMQ / Redis in a unit test).
"""

from __future__ import annotations

import ast
import importlib
import pathlib

import pika
import pytest

from cara.commands.core.DevResetCommand import DevResetCommand
from cara.queues import DEAD_LETTER_QUEUE
from cara.support import Process, ProcessFailedException

_MODULE = importlib.import_module("cara.commands.core.DevResetCommand")


def _config(key, default=None):
    values = {
        "app.env": "local",
        "database.default": "app",
        "database.drivers": {"app": {"host": "127.0.0.1"}},
    }
    return values.get(key, default)


class _Cache:
    def __init__(self, fails: bool = False) -> None:
        self.flushed = False
        self.fails = fails

    def flush(self) -> None:
        if self.fails:
            raise ConnectionError("redis is down")
        self.flushed = True


class _Channel:
    def __init__(self, broker: _Broker) -> None:
        self.broker = broker

    def _refuse(self, name: str) -> None:
        code = self.broker.refusals.get(name)
        if code is not None:
            raise pika.exceptions.ChannelClosedByBroker(code, f"refused {name}")

    def queue_purge(self, queue: str) -> None:
        self._refuse(queue)
        self.broker.purged.append(queue)

    def queue_delete(self, queue: str, if_unused: bool, if_empty: bool) -> None:
        self._refuse(queue)
        self.broker.deleted.append(queue)


class _Broker:
    def __init__(self, refusals: dict[str, int] | None = None) -> None:
        self.refusals = refusals or {}
        self.purged: list[str] = []
        self.deleted: list[str] = []
        self.closed = False

    def channel(self) -> _Channel:
        return _Channel(self)

    def close(self) -> None:
        self.closed = True


class _Reset(DevResetCommand):
    name = "dev:reset"

    def __init__(self, *, stop: Process | None = None, rebuild: Process | None = None):
        super().__init__(None)
        self.stop = stop
        self.rebuild = rebuild
        self.truncated = False
        self.messages: list[str] = []

    def line(self, message: str = "") -> None:
        self.messages.append(message)

    info = warning = line

    def error(self, message: str, **_kwargs) -> None:
        self.messages.append(message)

    def queue_names(self) -> set[str]:
        return {"alpha", "beta"}

    def worker_stop_process(self) -> Process | None:
        return self.stop

    def topology_rebuild_process(self) -> Process | None:
        return self.rebuild

    def _truncate(self) -> None:
        self.truncated = True


@pytest.fixture
def cache(monkeypatch: pytest.MonkeyPatch) -> _Cache:
    monkeypatch.setattr(_MODULE, "config", _config)
    store = _Cache()
    monkeypatch.setattr(_MODULE, "Cache", store)
    return store


def _broker_down(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(_params):
        raise pika.exceptions.AMQPConnectionError("connection refused")

    monkeypatch.setattr(_MODULE.pika, "BlockingConnection", refuse)


def _broker_up(monkeypatch: pytest.MonkeyPatch, broker: _Broker) -> None:
    monkeypatch.setattr(_MODULE.pika, "BlockingConnection", lambda _params: broker)


def test_a_broker_that_is_down_stops_the_reset_before_the_wipe(monkeypatch, cache):
    _broker_down(monkeypatch)
    command = _Reset()

    with pytest.raises(RuntimeError, match="AMQP connect failed"):
        command.handle(db=True, yes=True)

    assert command.truncated is False
    assert not any("Reset complete" in message for message in command.messages)


def test_a_broker_that_is_down_says_what_the_purge_did_not_do(monkeypatch, cache):
    """It names the step that failed and how to finish it, and nothing about
    the steps around it: ``dev:snapshot restore`` runs this same ``handle()``
    AFTER its own restore, where "nothing after this step ran" misled."""
    _broker_down(monkeypatch)

    with pytest.raises(RuntimeError) as failure:
        _Reset().handle()

    message = str(failure.value)
    assert "the queues were not purged" in message
    assert "dev:reset --keep-queues to leave the queues as they are" in message
    assert "nothing after" not in message


def test_a_broker_that_is_down_under_dlx_never_offers_keep_queues(monkeypatch, cache):
    """``--keep-queues`` does not skip the ``--dlx`` step: the remedy is the
    broker."""
    _broker_down(monkeypatch)
    command = _Reset(rebuild=Process.command(["/bin/sh", "-c", "true"]))

    with pytest.raises(RuntimeError) as failure:
        command.handle(keep_queues=True, dlx=True)

    message = str(failure.value)
    assert "the queues were not dropped or re-declared" in message
    assert "Start the broker and run dev:reset --dlx." in message
    assert "--keep-queues" not in message


def test_a_failed_cache_flush_stops_the_reset_before_the_purge(monkeypatch):
    monkeypatch.setattr(_MODULE, "config", _config)
    monkeypatch.setattr(_MODULE, "Cache", _Cache(fails=True))
    broker = _Broker()
    _broker_up(monkeypatch, broker)
    command = _Reset()

    with pytest.raises(ConnectionError):
        command.handle(db=True, yes=True)

    assert broker.purged == []
    assert command.truncated is False


def test_the_purge_empties_the_dead_letter_queue_and_skips_only_missing_queues(
    monkeypatch, cache
):
    broker = _Broker(refusals={"beta": 404})
    _broker_up(monkeypatch, broker)
    command = _Reset()

    assert command.handle(db=True, yes=True) == 0

    assert sorted(broker.purged) == sorted(["alpha", DEAD_LETTER_QUEUE])
    assert broker.closed is True
    assert command.truncated is True


def test_a_purge_the_broker_refuses_is_a_failure(monkeypatch, cache):
    broker = _Broker(refusals={"alpha": 403})
    _broker_up(monkeypatch, broker)
    command = _Reset()

    with pytest.raises(pika.exceptions.ChannelClosedByBroker):
        command.handle(db=True, yes=True)

    assert command.truncated is False


def test_kill_workers_is_refused_without_the_applications_stop_command(cache):
    command = _Reset()

    assert command.handle(kill_workers=True) == 1

    assert cache.flushed is False
    assert any("--kill-workers" in message for message in command.messages)


def test_kill_workers_runs_the_applications_stop_command_first(monkeypatch, cache):
    broker = _Broker()
    _broker_up(monkeypatch, broker)
    command = _Reset(
        stop=Process.command(["/bin/sh", "-c", "echo stopped queue_work 42"])
    )

    assert command.handle(kill_workers=True) == 0

    assert "    stopped queue_work 42" in command.messages
    assert cache.flushed is True


def test_a_worker_that_survives_the_stop_aborts_the_reset(monkeypatch, cache):
    command = _Reset(stop=Process.command(["/bin/sh", "-c", "exit 1"]))

    with pytest.raises(ProcessFailedException):
        command.handle(db=True, yes=True, kill_workers=True)

    assert cache.flushed is False
    assert command.truncated is False


def test_dlx_is_refused_without_the_applications_topology_command(cache):
    command = _Reset()

    assert command.handle(dlx=True) == 1

    assert cache.flushed is False
    assert any("--dlx" in message for message in command.messages)


def test_dlx_re_declares_what_it_deleted(monkeypatch, cache, tmp_path):
    broker = _Broker()
    _broker_up(monkeypatch, broker)
    marker = tmp_path / "declared"
    command = _Reset(rebuild=Process.command(["/bin/sh", "-c", f"touch {marker}"]))

    assert command.handle(keep_queues=True, dlx=True) == 0

    assert sorted(broker.deleted) == ["alpha", "beta"]
    assert marker.exists()


def test_a_failed_re_declare_fails_the_reset(monkeypatch, cache):
    broker = _Broker()
    _broker_up(monkeypatch, broker)
    command = _Reset(rebuild=Process.command(["/bin/sh", "-c", "exit 3"]))

    with pytest.raises(ProcessFailedException):
        command.handle(db=True, yes=True, keep_queues=True, dlx=True)

    assert command.truncated is False


def test_the_framework_never_pattern_kills() -> None:
    module_path = pathlib.Path(_MODULE.__file__)
    tree = ast.parse(module_path.read_text(), filename=str(module_path))
    literals = [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ]
    assert not [value for value in literals if value in {"pkill", "killall"}]
