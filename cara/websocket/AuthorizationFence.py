"""The fence that keeps an open socket inside the authority that admitted it.

A WebSocket is authorized ONCE, at the handshake, and then lives for hours.
Everything that admitted it can end while it is open: the device session is
revoked, the member leaves the group the channel belongs to, a role is taken
away. Without a re-check the socket keeps delivering frames to someone who no
longer has the right to read them — the HTTP twin answers 401/403 while the
stream beside it carries on.

So a socket that serves a private stream runs this fence beside its frame
loop (``Socket.serve_frames(fence_task, ...)``): every ``interval_seconds``
it re-asks each question in order, and the first answer that is not a yes
closes the socket with that question's close code. ``serve_frames`` returns
as soon as the fence task finishes, so the controller's ``finally`` runs.

FAIL CLOSED. An error while answering is not "the last answer still holds";
it is no answer. The failure is logged by its exception type only (a message
can carry a token or an address) and the socket is closed. A stream that
outlives a broken authority check is the leak this exists to stop.

"No answer" is not "no", though. By default the close carries the check's
own code, as if the answer had been no. A fence given
``unanswered_close_code`` closes with that code instead, so a client can
tell "your access ended" (do not reconnect) from "the server could not
check right now" (reconnect; the handshake re-authorizes from scratch). A
dashboard that stops reconnecting on "access revoked" otherwise stays dark
after one pool timeout during a re-check.

The questions are the caller's — a session-liveness read, a channel
re-authorization, anything awaitable that returns truthy for "still allowed".
Nothing here knows what a user, a session or a channel is.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any

from cara.facades import Log
from cara.websocket.FenceCheck import FenceCheck

__all__ = ["AuthorizationFence"]


class AuthorizationFence:
    """Re-check an established socket's authority until it fails or closes."""

    def __init__(
        self,
        socket: Any,
        checks: Sequence[FenceCheck],
        *,
        interval_seconds: float = 30.0,
        log_category: str = "websocket",
        unanswered_close_code: int | None = None,
        unanswered_reason: str = "",
    ) -> None:
        """
        Args:
            unanswered_close_code: The close code when a check RAISES instead
                of answering (e.g. 1011). None closes with the check's own
                code, as for a "no".
            unanswered_reason: The close reason sent with
                ``unanswered_close_code``.
        """
        if not checks:
            raise ValueError("AuthorizationFence needs at least one check")
        if interval_seconds < 0:
            raise ValueError("AuthorizationFence interval must not be negative")
        self._socket = socket
        self._checks = tuple(checks)
        self._interval = float(interval_seconds)
        self._category = log_category
        self._unanswered_code = unanswered_close_code
        self._unanswered_reason = unanswered_reason

    def start(self) -> asyncio.Task:
        """Run the fence as a task — the ``fence`` ``serve_frames`` waits on."""
        return asyncio.create_task(self.hold())

    async def hold(self) -> None:
        """Re-ask every check each interval; close on the first answer that
        is not a yes."""
        while self._socket.is_connected:
            await asyncio.sleep(self._interval)
            if not self._socket.is_connected:
                return
            for check in self._checks:
                answer = await self._answer(check)
                if answer:
                    continue
                if answer is None and self._unanswered_code is not None:
                    await self._socket.close(
                        self._unanswered_code, self._unanswered_reason
                    )
                else:
                    await self._socket.close(check.close_code, check.reason)
                return

    async def _answer(self, check: FenceCheck) -> bool | None:
        """True / False as the check answered; None when it raised instead."""
        try:
            return bool(await check.ask())
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            Log.warning(
                "WS %s revalidation failed closed: %s",
                check.name,
                type(exc).__name__,
                category=self._category,
            )
            return None
