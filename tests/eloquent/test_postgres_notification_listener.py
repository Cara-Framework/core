"""``PostgresNotificationListener``: wake on a NOTIFY, poll as the fallback.

The relay waits on this between idle iterations (``QueueRelayCommand``). The
fake session below is a real socket, so ``select`` behaves as it does on a
psycopg2 connection: readable when the server sent something, ``poll()``
moves it into ``notifies``.
"""

from __future__ import annotations

import os
import socket
import threading
import time

import pytest

from cara.eloquent.connections import PostgresNotificationListener


class _Cursor:
    def __init__(self, session):
        self.session = session

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, sql):
        if self.session.dead:
            raise OSError("server closed the connection")
        self.session.executed.append(sql)


class _Session:
    """A psycopg2 connection's LISTEN surface over a socketpair."""

    def __init__(self):
        self._ours, self._server = socket.socketpair()
        self._ours.setblocking(False)
        self.notifies: list[object] = []
        self.executed: list[str] = []
        self.autocommit = False
        self.closed = False
        self.dead = False

    def fileno(self):
        return self._ours.fileno()

    def cursor(self):
        return _Cursor(self)

    def notify(self):
        self._server.send(b"N")

    def poll(self):
        if self.dead:
            raise OSError("server closed the connection")
        try:
            while self._ours.recv(64):
                self.notifies.append(object())
        except BlockingIOError:
            pass

    def close(self):
        self.closed = True
        self._ours.close()
        self._server.close()


class _Clock:
    """Wall time plus a jump the test controls (``now += seconds``)."""

    def __init__(self):
        self._jump = 0.0

    @property
    def now(self):
        return time.monotonic() + self._jump

    @now.setter
    def now(self, value):
        self._jump += value - self.now

    def __call__(self):
        return self.now


def _listener(sessions, **kwargs):
    made: list[_Session] = []

    def _connect():
        session = sessions.pop(0)
        if isinstance(session, Exception):
            raise session
        made.append(session)
        return session

    return PostgresNotificationListener(
        _connect, "queue_job_delivery_relay", **kwargs
    ), made


def test_a_notification_wakes_the_wait_at_once():
    session = _Session()
    listener, _ = _listener([session])
    stop = threading.Event()
    threading.Timer(0.05, session.notify).start()

    started = time.monotonic()
    woke = listener.wait(5.0, stop)

    assert woke is True
    assert time.monotonic() - started < 1.0
    assert session.autocommit is True
    assert session.executed == ['LISTEN "queue_job_delivery_relay"']


def test_without_a_notification_the_wait_is_the_poll_interval():
    listener, _ = _listener([_Session()])

    started = time.monotonic()
    woke = listener.wait(0.2, threading.Event())

    assert woke is False
    assert 0.15 <= time.monotonic() - started < 1.0


def test_one_wake_consumes_every_pending_notification():
    session = _Session()
    listener, _ = _listener([session])
    stop = threading.Event()
    listener.wait(0.01, stop)  # opens the session
    for _ in range(5):
        session.notify()

    assert listener.wait(1.0, stop) is True
    assert session.notifies == []
    assert listener.wait(0.05, stop) is False


def test_stop_ends_the_wait_within_a_slice():
    listener, _ = _listener([_Session()])
    stop = threading.Event()
    threading.Timer(0.05, stop.set).start()

    started = time.monotonic()
    assert listener.wait(30.0, stop) is False
    assert time.monotonic() - started < 2.0


def test_a_failed_connect_polls_and_retries_after_the_backoff():
    clock = _Clock()
    session = _Session()
    listener, made = _listener([OSError("connection refused"), session], clock=clock)
    stop = threading.Event()

    assert listener.wait(0.01, stop) is False
    assert listener.listening is False
    clock.now += listener.RECONNECT_SECONDS / 2
    listener.wait(0.01, stop)
    assert made == []

    clock.now += listener.RECONNECT_SECONDS
    listener.wait(0.01, stop)
    assert made == [session]
    assert listener.listening is True


def test_a_session_lost_mid_wait_is_dropped_and_reopened():
    clock = _Clock()
    first, second = _Session(), _Session()
    listener, made = _listener([first, second], clock=clock)
    stop = threading.Event()
    listener.wait(0.01, stop)
    first.dead = True
    first.notify()

    assert listener.wait(0.05, stop) is False
    assert first.closed is True
    assert listener.listening is False

    clock.now += listener.RECONNECT_SECONDS
    listener.wait(0.01, stop)
    assert made == [first, second]


def test_an_idle_session_is_probed_before_it_is_trusted():
    clock = _Clock()
    first, second = _Session(), _Session()
    listener, made = _listener([first, second], clock=clock)
    stop = threading.Event()
    listener.wait(0.01, stop)

    clock.now += listener.PROBE_IDLE_SECONDS
    listener.wait(0.01, stop)
    assert first.executed[-1] == "SELECT 1"

    first.dead = True
    clock.now += listener.PROBE_IDLE_SECONDS
    listener.wait(0.01, stop)
    assert first.closed is True
    clock.now += listener.RECONNECT_SECONDS
    listener.wait(0.01, stop)
    assert made == [first, second]


def test_the_channel_must_be_an_identifier():
    with pytest.raises(ValueError):
        PostgresNotificationListener(lambda: None, 'relay"; DROP TABLE x; --')


@pytest.mark.skipif(
    os.getenv("CARA_RUN_INTEGRATION") != "1",
    reason="set CARA_RUN_INTEGRATION=1 (any reachable PostgreSQL database)",
)
def test_postgres_delivers_at_commit_and_never_on_rollback():
    import psycopg2  # local: heavy optional dep

    def _connect():
        return psycopg2.connect(dbname=os.getenv("DB_DATABASE", "postgres"))

    channel = f"cara_listener_test_{os.getpid()}"
    listener = PostgresNotificationListener(_connect, channel)
    stop = threading.Event()
    writer = _connect()
    try:
        assert listener.wait(0.01, stop) is False  # LISTEN is now in place
        with writer.cursor() as cursor:
            cursor.execute("SELECT pg_notify(%s, '')", [channel])
        assert listener.wait(0.2, stop) is False  # not committed yet
        writer.commit()
        assert listener.wait(2.0, stop) is True

        with writer.cursor() as cursor:
            cursor.execute("SELECT pg_notify(%s, '')", [channel])
        writer.rollback()
        assert listener.wait(0.3, stop) is False
    finally:
        writer.close()
        listener.close()
