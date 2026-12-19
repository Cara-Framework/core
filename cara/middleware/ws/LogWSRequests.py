from __future__ import annotations

import time
from collections.abc import Awaitable, Callable
from typing import Any

from cara.facades import Log
from cara.middleware.Middleware import Middleware
from cara.security import scope_client_ip
from cara.support import mask_ip
from cara.websocket import Socket


class LogWSRequests(Middleware):
    """Emit a visible line for every WebSocket lifecycle event.

    Mirrors the HTTP request log format so operators can see connect/disconnect
    events in the same server output as ``LogHttpRequests``.
    """

    async def handle(
        self, socket: Socket, next_fn: Callable[[Any], Awaitable[Any]]
    ) -> Any:
        # The client through the trusted-proxy walk, the address the
        # handshake throttle keys on: behind the edge proxy the scope's peer
        # is the proxy, one address for every connection. The peer's port
        # belongs to the client only when the peer IS the client.
        scope = socket.scope or {}
        ip = scope_client_ip(scope)
        client = scope.get("client")
        peer = client[0] if isinstance(client, (tuple, list)) and client else None
        port = client[1] if ip is not None and ip == peer and len(client) == 2 else "-"

        masked = mask_ip(str(ip)) if ip else "-"
        path = socket.path
        started = time.perf_counter()
        # Routine connect/close are debug-level — per-connection traffic would
        # flood the log otherwise. Only abnormal closes are elevated.
        Log.debug(
            "🔌 WS: %s:%s -> CONNECT %s", masked, port, path, category="cara.websocket"
        )

        try:
            result = await next_fn(socket)
        except Exception as e:
            elapsed = (time.perf_counter() - started) * 1000
            # Client-close race on send raises WebSocketException(4002) — benign.
            # RouteNotFoundException = client connected to an unregistered /ws
            # path (e.g. a live-feed client reached a process that does not
            # serve that route). Not a server fault — debug, not warning.
            name = type(e).__name__
            code = getattr(e, "code", None)
            is_benign = (
                name == "WebSocketException" and code == 4002
            ) or name == "RouteNotFoundException"
            msg = f"🔌 WS: {masked}:{port} -> CLOSE {path} ✗ {name} | {elapsed:.2f}ms"
            if is_benign:
                Log.debug(msg, category="cara.websocket")
            else:
                Log.warning(msg, category="cara.websocket")
            raise
        else:
            elapsed = (time.perf_counter() - started) * 1000
            Log.debug(
                "🔌 WS: %s:%s -> CLOSE %s ✓ | %.2fms",
                masked,
                port,
                path,
                elapsed,
                category="cara.websocket",
            )
            return result
