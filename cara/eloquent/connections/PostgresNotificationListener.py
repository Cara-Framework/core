"""A PostgreSQL ``LISTEN`` session that a polling loop waits on."""

from __future__ import annotations

import contextlib
import logging
import select
import threading
import time
from collections.abc import Callable
from typing import Any

_logger = logging.getLogger("cara.database")


class PostgresNotificationListener:
    """Wait for a ``NOTIFY`` on one channel, or for the poll interval.

    A loop that polls the database for work (the queue relay) calls
    :meth:`wait` where it used to sleep. A writer that makes work due runs
    ``SELECT pg_notify(<channel>, '')`` inside its own transaction, and the
    server delivers it at COMMIT (never on rollback), so the loop wakes on a
    committed change within a round trip instead of a poll interval later.

    The notification is a hint; the poll stays the authority. Postgres
    delivers a NOTIFY only to sessions listening when it commits, so a
    reconnecting listener can miss one, and :meth:`wait` therefore never
    sleeps past ``timeout``. A failed session is dropped, the wait degrades
    to a plain sleep, and a new session is tried at most every
    :attr:`RECONNECT_SECONDS`. A session idle for :attr:`PROBE_IDLE_SECONDS`
    answers ``SELECT 1`` first: a socket a network silently dropped never
    turns readable, and would otherwise turn every wake-up into a poll.

    The session is a connection of its own, outside the pool (it is held for
    the life of the process), in autocommit: ``LISTEN`` inside an open
    transaction takes effect only at its commit.
    """

    RECONNECT_SECONDS = 5.0
    PROBE_IDLE_SECONDS = 30.0
    #: The longest single ``select``: a stop request is seen within it.
    _SLICE_SECONDS = 0.5

    def __init__(
        self,
        connect: Callable[[], Any],
        channel: str,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not channel or not channel.replace("_", "").isalnum():
            raise ValueError(f"Invalid notification channel: {channel!r}.")
        self._connect = connect
        self.channel = channel
        self._clock = clock
        self._session: Any = None
        self._next_connect_at = 0.0
        self._last_heard_at = 0.0

    @property
    def listening(self) -> bool:
        return self._session is not None

    def wait(self, timeout: float, stop: threading.Event) -> bool:
        """Block until a notification, ``stop``, or ``timeout`` seconds.

        Returns True when a notification arrived. Every notification pending
        on the session is consumed: one wake-up answers all of them, since
        the loop re-reads the whole state anyway.
        """
        deadline = self._clock() + max(float(timeout), 0.0)
        session = self._ready_session()
        if session is None:
            stop.wait(timeout)
            return False
        try:
            while not stop.is_set():
                if self._drain(session):
                    return True
                remaining = deadline - self._clock()
                if remaining <= 0:
                    return False
                readable, _, _ = select.select(
                    [session], [], [], min(remaining, self._SLICE_SECONDS)
                )
                if readable:
                    session.poll()
            return False
        except Exception as exc:
            self._drop(exc)
            stop.wait(max(deadline - self._clock(), 0.0))
            return False

    def close(self) -> None:
        session, self._session = self._session, None
        if session is not None:
            with contextlib.suppress(Exception):
                session.close()

    def _drain(self, session: Any) -> bool:
        if not session.notifies:
            return False
        session.notifies.clear()
        self._last_heard_at = self._clock()
        return True

    def _ready_session(self) -> Any:
        now = self._clock()
        if self._session is not None:
            if now - self._last_heard_at < self.PROBE_IDLE_SECONDS:
                return self._session
            try:
                with self._session.cursor() as cursor:
                    cursor.execute("SELECT 1")
                self._last_heard_at = now
                return self._session
            except Exception as exc:
                self._drop(exc)
        if now < self._next_connect_at:
            return None
        session = None
        try:
            session = self._connect()
            session.autocommit = True
            with session.cursor() as cursor:
                # The channel is validated as an identifier in __init__.
                cursor.execute(f'LISTEN "{self.channel}"')
        except Exception as exc:
            if session is not None:
                with contextlib.suppress(Exception):
                    session.close()
            self._next_connect_at = now + self.RECONNECT_SECONDS
            _logger.warning(
                "LISTEN %s unavailable; polling only until it reconnects: %s",
                self.channel,
                exc,
            )
            return None
        self._session = session
        self._last_heard_at = now
        return session

    def _drop(self, exc: BaseException) -> None:
        _logger.warning(
            "LISTEN %s session lost; polling only until it reconnects: %s",
            self.channel,
            exc,
        )
        self.close()
        self._next_connect_at = self._clock() + self.RECONNECT_SECONDS
