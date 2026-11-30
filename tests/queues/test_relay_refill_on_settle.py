"""A freed broker-window slot is refilled at the settlement's commit, not at a poll.

Load proof 2026-10-29: the relay refilled a queue's window (= the pool's
concurrency) only on its next idle poll, so every worker slot idled up to a
poll interval per job and lane throughput was bound by the refill, not the
marketplace. A terminal settlement now runs ``pg_notify`` in its own
statement (``_relay_wake_sql``: the UPDATE and the notify are one round trip,
delivered at that transaction's commit) and the relay waits on a ``LISTEN``
session (``PostgresNotificationListener``) instead of sleeping. A dispatch's
INSERT carries the same wake-up, so a drift pass of 150,000 pushes pays no
extra statement per push (``test_hunt3_big_channel_postgres``).
The window itself stays the pool's concurrency: it is what keeps the fair
claim, not RabbitMQ, deciding which tenant's row starts next.
"""

from __future__ import annotations

import importlib
import threading
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from cara.commands.core.QueueHooksCommand import QueueHooksCommand
from cara.commands.core.QueueRelayCommand import QueueRelayCommand
from cara.queues.delivery import DeliveryLeaseLost, QueueJobDeliveryStore

relay_module = importlib.import_module("cara.commands.core.QueueRelayCommand")


class _DB:
    """Records statements in order; one row whose settlement CAS may miss."""

    def __init__(self, *, settles: bool = True, status: str = "processing"):
        self.settles = settles
        self.status = status
        self.log: list[tuple[str, object]] = []

    @contextmanager
    def transaction(self):
        self.log.append(("begin", None))
        yield self
        self.log.append(("commit", None))

    def select_one(self, sql, params=None):
        if sql.startswith("SELECT status"):
            self.log.append(("read", "status"))
            return {"status": self.status}
        assert sql.startswith("WITH settled AS (UPDATE queue_job_delivery SET ")
        self.log.append(("settle", sql[sql.index(") SELECT") + 2 :], params[-1]))
        return {"job_id": "job-1"} if self.settles else None

    def listener(self, channel):
        return SimpleNamespace(channel=channel)


class _Application:
    def __init__(self, db):
        self.db = db

    def has(self, key):
        return key == "DB"

    def make(self, key):
        return self.db


def _store(db):
    return QueueJobDeliveryStore(
        _Application(db), SimpleNamespace(), {"canonical_queues": ("sync",)}
    )


#: The settlement's write, ending in the wake-up on the relay's channel.
_SETTLE_AND_NOTIFY = (
    "settle",
    "SELECT settled.job_id, pg_notify(%s, '') FROM settled",
    QueueJobDeliveryStore.RELAY_CHANNEL,
)


@pytest.mark.parametrize("status", ["completed", "dead_lettered", "retry_scheduled"])
def test_a_terminal_settlement_wakes_the_relay_in_its_own_statement(status):
    db = _DB()
    store = _store(db)

    with db.transaction():
        store._settle("job-1", "lease-1", status, db=db)

    assert db.log == [
        ("begin", None),
        _SETTLE_AND_NOTIFY,
        ("commit", None),
    ]


def test_a_settlement_that_lost_its_lease_does_not_wake_the_relay():
    # The UPDATE matched no row, so its ``FROM settled`` selects none and
    # ``pg_notify`` is never evaluated.
    db = _DB(settles=False, status="pending")
    store = _store(db)

    with pytest.raises(DeliveryLeaseLost):
        store._settle("job-1", "lease-1", "completed", db=db)

    assert db.log == [_SETTLE_AND_NOTIFY, ("read", "status")]


def test_the_relay_listens_on_the_channel_settlements_notify():
    db = _DB()
    store = _store(db)

    assert store.open_relay_listener().channel == store.RELAY_CHANNEL
    store._settle("job-1", "lease-1", "completed", db=db)
    assert db.log[-1][-1] == store.RELAY_CHANNEL


class _Listener:
    def __init__(self, wakes: int):
        self.wakes = wakes
        self.waits: list[float] = []
        self.closed = False

    def wait(self, timeout, stop):
        self.waits.append(timeout)
        if len(self.waits) >= self.wakes:
            stop.set()
        return True

    def close(self):
        self.closed = True


def _run_loop(monkeypatch, command, listener_factory, results):
    driver = SimpleNamespace(open_relay_listener=listener_factory)
    monkeypatch.setattr(relay_module, "Queue", SimpleNamespace(driver=lambda _n: driver))
    monkeypatch.setattr(relay_module, "start_http_server", lambda **_k: None)
    monkeypatch.setattr(command, "_start_sidecars", lambda _d, _s: None)
    sleeps: list[float] = []
    original_wait = threading.Event.wait

    def _wait(event, timeout=None):
        sleeps.append(timeout)
        return original_wait(event, 0)

    monkeypatch.setattr(threading.Event, "wait", _wait)
    calls = iter(results)

    def _callback(_driver, stop):
        try:
            return next(calls)
        except StopIteration:
            stop.set()
            return {"claimed": 0}

    exit_code = command._handle_loop(once=False, poll_interval=0.25, callback=_callback)
    return exit_code, sleeps


def test_an_idle_relay_waits_on_the_listener_and_a_busy_one_never_waits(monkeypatch):
    listener = _Listener(wakes=2)
    command = QueueRelayCommand.__new__(QueueRelayCommand)

    exit_code, sleeps = _run_loop(
        monkeypatch,
        command,
        lambda: listener,
        [{"published": 3}, {"claimed": 0}, {"published": 1}, {"claimed": 0}],
    )

    assert exit_code == 0
    # Each idle iteration waits on the listener for at most the poll
    # interval; an iteration that published goes straight on. Nothing sleeps.
    assert listener.waits == [0.25, 0.25]
    assert sleeps == []
    assert listener.closed is True


def test_the_hooks_loop_keeps_the_plain_poll(monkeypatch):
    command = QueueHooksCommand.__new__(QueueHooksCommand)

    def _never():
        raise AssertionError("the hooks loop opened the relay's listener")

    exit_code, sleeps = _run_loop(monkeypatch, command, _never, [{"claimed": 0}])

    assert exit_code == 0
    assert 0.25 in sleeps
