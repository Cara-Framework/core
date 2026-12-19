"""Broker topology declaration: the 406-replace protocol and the DLQ trio.

Two behaviours have to hold no matter which application drives the reconcile:

* a queue whose arguments disagree with the driver's contract is replaced
  through ONE door, ``delete_drained_queue``: a fresh passive inspect on its
  own channel immediately before a PLAIN delete, refusing a queue that holds a
  message or a consumer. RabbitMQ 4.3 answers ``if_unused`` / ``if_empty`` on a
  quorum queue with 540 NOT_IMPLEMENTED and closes the connection, and every
  canonical queue and the DLQ are quorum, so no flag is ever sent. What keeps
  the queue idle between the inspect and the delete is the deploy's own
  boundary: ``deploy.sh`` stops every application process before it runs
  ``queue:topology``. Any broker closure reaches the caller as a
  ``QueueException`` naming the queue;
* the dead-letter binding is ``dead.#``. The driver's dead-letter routing key
  is ``dead.<queue name>`` and canonical queue names contain dots, so the
  single-word ``dead.*`` this used to be silently dropped every dead-letter for
  a dotted queue.
"""

from __future__ import annotations

import importlib
from types import SimpleNamespace

import pika
import pytest

from cara.exceptions import QueueException
from cara.queues.QueueState import (
    DEAD_LETTER_BINDING,
    DEAD_LETTER_EXCHANGE,
    DEAD_LETTER_QUEUE,
    QueueState,
    declare_dead_letter_topology,
    ensure_exact_queue,
    format_queue_states,
    inspect_queue,
)

# Module handle (``cara.queues.QueueState`` the barrel name is the dataclass).
queue_state_module = importlib.import_module("cara.queues.QueueState")

QUORUM = {"x-queue-type": "quorum", "x-delivery-limit": 5}
QUORUM_DRIFTED = {"x-queue-type": "quorum", "x-delivery-limit": 10}


class _FakeChannel:
    """One channel of a broker modelled on RabbitMQ 4.3's answers."""

    def __init__(self, connection: _FakeConnection) -> None:
        if not connection.is_open:
            # pika refuses a channel on a connection the broker already closed.
            raise pika.exceptions.ConnectionWrongStateError(
                "Channel allocation requires an open connection"
            )
        self._connection = connection
        self.is_open = True

    def _broker_closes(self, exc: Exception) -> None:
        self.is_open = False
        if isinstance(exc, pika.exceptions.AMQPConnectionError):
            self._connection.is_open = False
        raise exc

    def queue_declare(self, *, queue: str, passive: bool = False, **kwargs):
        state = self._connection.queues.get(queue)
        if passive:
            if self._connection.fail_inspect is not None:
                self._broker_closes(self._connection.fail_inspect)
            if state is None:
                self._broker_closes(
                    pika.exceptions.ChannelClosedByBroker(404, "NOT_FOUND")
                )
            return SimpleNamespace(
                method=SimpleNamespace(
                    message_count=state["messages"],
                    consumer_count=state["consumers"],
                )
            )
        self._connection.declares.append((queue, kwargs.get("arguments")))
        if state is not None and state["arguments"] != kwargs.get("arguments"):
            # A consumer or a message may arrive right after the refusal.
            race = self._connection.after_refused_declare.pop(queue, None)
            if race is not None:
                state["messages"], state["consumers"] = race
            self._broker_closes(
                pika.exceptions.ChannelClosedByBroker(406, "PRECONDITION_FAILED")
            )
        self._connection.queues[queue] = {
            "messages": 0,
            "consumers": 0,
            "arguments": kwargs.get("arguments"),
        }
        return SimpleNamespace(method=SimpleNamespace(message_count=0, consumer_count=0))

    def queue_delete(
        self, *, queue: str, if_unused: bool = False, if_empty: bool = False
    ):
        self._connection.delete_calls.append((queue, if_unused, if_empty))
        if self._connection.fail_delete is not None:
            self._broker_closes(self._connection.fail_delete)
        state = self._connection.queues.get(queue)
        if state is None:
            return
        quorum = (state["arguments"] or {}).get("x-queue-type") == "quorum"
        if quorum and (if_unused or if_empty):
            # rabbit_quorum_queue:delete/4 -> not_implemented, a CONNECTION close.
            self._broker_closes(
                pika.exceptions.ConnectionClosedByBroker(
                    540,
                    "NOT_IMPLEMENTED - queue.delete operations with if-unused "
                    "flag set are not supported by quorum queues",
                )
            )
        if (if_unused and state["consumers"]) or (if_empty and state["messages"]):
            self._broker_closes(
                pika.exceptions.ChannelClosedByBroker(406, "PRECONDITION_FAILED")
            )
        # No flag: the broker deletes whatever is there, work included.
        self._connection.queues.pop(queue)
        self._connection.deleted.append(queue)

    def exchange_declare(self, *, exchange: str, exchange_type: str, durable: bool):
        self._connection.exchanges.append((exchange, exchange_type, durable))

    def queue_bind(self, *, queue: str, exchange: str, routing_key: str):
        self._connection.bindings.append((queue, exchange, routing_key))

    def close(self) -> None:
        self.is_open = False


class _FakeConnection:
    def __init__(
        self,
        queues: dict | None = None,
        *,
        after_refused_declare: dict[str, tuple[int, int]] | None = None,
        fail_inspect: Exception | None = None,
        fail_delete: Exception | None = None,
    ) -> None:
        self.queues = queues or {}
        self.declares: list[tuple[str, dict | None]] = []
        self.deleted: list[str] = []
        self.delete_calls: list[tuple[str, bool, bool]] = []
        self.exchanges: list[tuple[str, str, bool]] = []
        self.bindings: list[tuple[str, str, str]] = []
        self.after_refused_declare = dict(after_refused_declare or {})
        self.fail_inspect = fail_inspect
        self.fail_delete = fail_delete
        self.is_open = True

    def channel(self) -> _FakeChannel:
        return _FakeChannel(self)

    def close(self) -> None:
        self.is_open = False


def _existing(arguments: dict, *, messages: int = 0, consumers: int = 0) -> dict:
    return {"messages": messages, "consumers": consumers, "arguments": arguments}


def test_inspect_queue_returns_none_for_a_missing_queue() -> None:
    assert inspect_queue(_FakeConnection(), "absent") is None


def test_inspect_queue_reports_depth_and_consumers() -> None:
    connection = _FakeConnection({"alpha": _existing({}, messages=4, consumers=2)})
    assert inspect_queue(connection, "alpha") == QueueState(
        name="alpha", messages=4, consumers=2
    )


def test_ensure_exact_queue_declares_a_missing_queue_once() -> None:
    connection = _FakeConnection()
    ensure_exact_queue(connection, "alpha", {"x-queue-type": "quorum"})
    assert connection.queues["alpha"]["arguments"] == {"x-queue-type": "quorum"}
    assert connection.deleted == []
    assert connection.delete_calls == []


def test_ensure_exact_queue_replaces_a_drained_quorum_queue_with_a_plain_delete() -> None:
    """The losing scenario: a drifted quorum queue (the DLQ, every canonical
    queue) used to get ``if_unused``/``if_empty``, which RabbitMQ answers with
    540 and a closed connection, so no quorum queue could ever be replaced."""
    connection = _FakeConnection({"alpha": _existing(QUORUM)})

    ensure_exact_queue(connection, "alpha", QUORUM_DRIFTED)

    assert connection.delete_calls == [("alpha", False, False)]
    assert connection.deleted == ["alpha"]
    assert connection.queues["alpha"]["arguments"] == QUORUM_DRIFTED
    assert connection.is_open is True


def test_ensure_exact_queue_replaces_an_empty_incompatible_queue() -> None:
    connection = _FakeConnection({"alpha": _existing({"x-queue-type": "classic"})})
    ensure_exact_queue(connection, "alpha", {"x-queue-type": "quorum"})
    assert connection.delete_calls == [("alpha", False, False)]
    assert connection.deleted == ["alpha"]
    assert connection.queues["alpha"]["arguments"] == {"x-queue-type": "quorum"}


def test_ensure_exact_queue_refuses_to_replace_an_active_incompatible_queue() -> None:
    connection = _FakeConnection({"alpha": _existing(QUORUM, messages=3)})
    with pytest.raises(QueueException) as excinfo:
        ensure_exact_queue(connection, "alpha", QUORUM_DRIFTED)
    assert "'alpha'" in str(excinfo.value)
    assert "alpha(messages=3, consumers=0)" in str(excinfo.value)
    assert connection.deleted == []
    assert connection.delete_calls == []


def test_a_consumer_attached_after_the_406_blocks_the_replacement() -> None:
    """The inspect that counts is the one right before the delete, not one
    taken before the declaration: a consumer that attached in between keeps
    its queue, and the operator is told which state blocked it."""
    connection = _FakeConnection(
        {"alpha": _existing(QUORUM)},
        after_refused_declare={"alpha": (0, 1)},
    )

    with pytest.raises(QueueException) as excinfo:
        ensure_exact_queue(connection, "alpha", QUORUM_DRIFTED)

    assert "alpha(messages=0, consumers=1)" in str(excinfo.value)
    assert connection.deleted == []
    assert connection.delete_calls == []
    assert connection.queues["alpha"]["arguments"] == QUORUM


@pytest.mark.parametrize(
    "closure",
    [
        pika.exceptions.ConnectionClosedByBroker(320, "CONNECTION_FORCED"),
        pika.exceptions.ChannelClosedByBroker(403, "ACCESS_REFUSED"),
    ],
    ids=["connection", "channel"],
)
def test_a_broker_closure_during_the_replacement_names_the_queue(
    closure: Exception,
) -> None:
    connection = _FakeConnection({"alpha": _existing(QUORUM)}, fail_delete=closure)

    with pytest.raises(QueueException) as excinfo:
        ensure_exact_queue(connection, "alpha", QUORUM_DRIFTED)

    assert "'alpha'" in str(excinfo.value)
    assert excinfo.value.__cause__ is closure
    assert connection.deleted == []


@pytest.mark.parametrize(
    "closure",
    [
        pika.exceptions.ConnectionClosedByBroker(320, "CONNECTION_FORCED"),
        pika.exceptions.ChannelClosedByBroker(403, "ACCESS_REFUSED"),
    ],
    ids=["connection", "channel"],
)
def test_a_broker_closure_during_the_doors_inspect_names_the_queue(
    closure: Exception,
) -> None:
    connection = _FakeConnection({"alpha": _existing(QUORUM)}, fail_inspect=closure)

    with pytest.raises(QueueException) as excinfo:
        queue_state_module.delete_drained_queue(connection, "alpha", purpose="retire")

    assert "'alpha'" in str(excinfo.value)
    assert excinfo.value.__cause__ is closure
    assert connection.delete_calls == []


def test_the_door_on_a_connection_the_broker_already_closed_names_the_queue() -> None:
    connection = _FakeConnection({"alpha": _existing(QUORUM)})
    connection.is_open = False

    with pytest.raises(QueueException, match="'alpha'") as excinfo:
        queue_state_module.delete_drained_queue(connection, "alpha", purpose="retire")

    assert isinstance(excinfo.value.__cause__, pika.exceptions.ConnectionWrongStateError)


def test_the_door_skips_an_absent_queue_and_never_sends_a_flag() -> None:
    absent = _FakeConnection()
    assert (
        queue_state_module.delete_drained_queue(absent, "alpha", purpose="retire")
        is False
    )
    assert absent.delete_calls == []

    drained = _FakeConnection({"alpha": _existing(QUORUM)})
    assert (
        queue_state_module.delete_drained_queue(drained, "alpha", purpose="retire")
        is True
    )
    assert drained.delete_calls == [("alpha", False, False)]
    assert drained.is_open is True


def test_the_door_refuses_a_queue_that_holds_work() -> None:
    connection = _FakeConnection({"alpha": _existing(QUORUM, messages=2, consumers=1)})

    with pytest.raises(QueueException) as excinfo:
        queue_state_module.delete_drained_queue(connection, "alpha", purpose="retire")

    assert str(excinfo.value) == (
        "Refusing to retire queue 'alpha' while it holds work: "
        "alpha(messages=2, consumers=1)"
    )
    assert connection.delete_calls == []


def test_declare_dead_letter_topology_uses_the_framework_names_and_hash_binding() -> None:
    connection = _FakeConnection()
    channel = connection.channel()
    driver = SimpleNamespace(
        dead_letter_queue_arguments=lambda: {"x-queue-type": "quorum"}
    )

    declare_dead_letter_topology(driver, connection, channel)

    assert connection.exchanges == [(DEAD_LETTER_EXCHANGE, "topic", True)]
    assert DEAD_LETTER_QUEUE in connection.queues
    assert connection.bindings == [
        (DEAD_LETTER_QUEUE, DEAD_LETTER_EXCHANGE, DEAD_LETTER_BINDING)
    ]


def test_dead_letter_binding_matches_a_dotted_canonical_queue_routing_key() -> None:
    # AMQPDriver.canonical_queue_arguments sets x-dead-letter-routing-key to
    # f"dead.{queue_name}". "dead.*" matches exactly one word after "dead.",
    # so a dotted queue name needs "#".
    assert DEAD_LETTER_BINDING == "dead.#"
    routing_key = "dead.connector.amazon"
    assert routing_key.startswith("dead.")
    assert len(routing_key.split(".")) > 2


def test_format_queue_states_names_what_blocked_the_operator() -> None:
    rendered = format_queue_states([QueueState(name="alpha", messages=2, consumers=1)])
    assert rendered == "alpha(messages=2, consumers=1)"
