"""Per-principal rate limit on WebSocket handshakes.

The principal is the signed-in account when ``ws.auth`` ran first, else the
client address (see ``Throttle._principal``).

Sibling of the HTTP ``ThrottleRequests`` middleware. HTTP routes have
named throttles wired through the ``throttle:<name>`` alias; public
WebSocket upgrades had no equivalent until this middleware. A client
loop-connecting to ``/ws/deals`` could open hundreds of sockets per
second and starve the connection pool, the broadcaster's per-channel
fan-out, and (downstream) the Redis pub/sub subscriber count — no
HTTP throttle middleware reaches the upgrade because the request
never crosses the HTTP capsule.

Opt-in: routes that want the protection declare
``middleware=["ws.throttle"]`` (or ``"ws.throttle:<name>"`` to target
a named bucket). The alias is registered in
:meth:`MiddlewareProvider._register_core_ws_aliases`.

The implementation mirrors ``ThrottleRequests`` for parity:

  * IP resolution is gated on the same trusted-proxy CIDR
    (``_is_trusted_proxy`` from ``cara.http.request.Request``) — an
    attacker who can set ``X-Forwarded-For`` but isn't behind a
    trusted proxy is still bucketed under their real peer IP.
  * The bucket key includes the matched route's PATTERN so different
    public channels (``/ws/deals`` vs ``/ws/live/products``) don't
    starve each other, while every parameter value of one channel
    (``/ws/products/@product_id``) spends the same bucket.
  * Per-bucket limits come from ``rate.<name>`` config keys
    (e.g. ``rate.ws_connect``) so ops can tune without a code change.
  * The handshake spends from the same GCRA authority HTTP does. A cache
    failure closes the handshake: there is no availability mode that lets
    a connection through uncounted.
  * Limit-exceeded rejects with WebSocket close code 4008, which
    the framework already documents in
    :class:`cara.exceptions.types.websocket.WebSocketException` as
    "Rate limit exceeded". Sitting in the 4000-4999 application-
    specific range keeps it from colliding with the protocol-level
    1008 (policy violation) so clients can branch on "throttled"
    cleanly. The browser surfaces it as a standard close event so
    the consumer's reconnect-backoff kicks in without an error path.
  * A refusal says WHEN to come back, as the HTTP 429 does: the close
    reason is the JSON ``{"retry_after": <whole seconds>}`` from the
    bucket's own decision (a few bytes, well inside the 123-byte limit
    on a close reason). A client that knocked again sooner would be
    refused and spend the very bucket it is waiting on. An unmetered
    refusal (the limiter's cache is down) has no such answer and sends
    no reason; the client keeps its own backoff.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import Callable
from typing import Any

from cara.configuration import config
from cara.context import ExecutionContext
from cara.exceptions import ServiceUnavailableException, WebSocketException
from cara.facades import Log
from cara.http.request.Request import _is_trusted_proxy
from cara.middleware.Middleware import Middleware
from cara.rates import Limit, attempt_rate_limit
from cara.support import mask_ip
from cara.websocket import Socket

_RATE_LIMIT_CLOSE_CODE = 4008  # WebSocketException docs: "Rate limit exceeded"
_DEFAULT_LIMIT_PER_MINUTE = 30
_DEFAULT_WINDOW_SECONDS = 60


class Throttle(Middleware):
    """Per-principal, per-channel rate limit on WebSocket handshakes. Mirrors the
    contract of the HTTP ``ThrottleRequests`` middleware so the same ops
    dashboards / alerts can cover both transports."""

    def __init__(self, application, name: str = "ws_connect"):
        super().__init__(application)
        self.name = name

    async def handle(self, socket: Socket, next_fn: Callable):
        count, window = self._limits()
        ip = self._client_ip(socket)
        path = self._path(socket)
        principal = self._principal(socket, ip)
        limit = Limit(count, window).by(f"ws:{self.name}:{principal}:{path}")

        try:
            # A synchronous Redis EVAL: run off the event loop so a slow Redis
            # stalls this handshake only, not the worker (see ThrottleRequests).
            decision = await ExecutionContext.run_in_thread(attempt_rate_limit, limit)
        except ServiceUnavailableException as e:
            Log.warning(
                "WebSocket throttle cache failure for key %s; failing closed. %s",
                limit.key,
                e,
                category="cara.websocket",
            )
            await self._refuse(socket, retry_after=None)
            raise WebSocketException(
                "WebSocket rate limiter temporarily unavailable",
                _RATE_LIMIT_CLOSE_CODE,
            ) from e

        if not decision.allowed:
            Log.warning(
                "WebSocket throttle exceeded: ip=%s path=%s name=%s limit=%s",
                mask_ip(ip),
                path,
                self.name,
                count,
                category="cara.websocket",
            )
            await self._refuse(socket, retry_after=decision.retry_after)
            raise WebSocketException(
                f"WebSocket connect rate exceeded (>{count} per {window}s)",
                _RATE_LIMIT_CLOSE_CODE,
            )

        return await next_fn(socket)

    @staticmethod
    async def _refuse(socket: Socket, *, retry_after: int | None) -> None:
        """Close the handshake with 4008, naming when to come back.

        ``retry_after`` (whole seconds, at least 1) rides the close reason as
        ``{"retry_after": n}``; ``None`` — nothing measured — sends no reason.
        """
        reason = ""
        if retry_after is not None:
            reason = json.dumps(
                {"retry_after": max(1, int(retry_after))}, separators=(",", ":")
            )
        with contextlib.suppress(OSError, RuntimeError, AttributeError, ConnectionError):
            await socket.close(code=_RATE_LIMIT_CLOSE_CODE, reason=reason)

    def _limits(self) -> tuple[int, int]:
        """Read per-named-throttle limit + window from config.

        ``rate.ws_connect.limit`` / ``rate.ws_connect.window`` are
        the canonical knobs; falls back to the module defaults if the
        env hasn't set them so the middleware is safe to enable
        without a config change.
        """
        try:
            limit = int(config(f"rate.{self.name}.limit", _DEFAULT_LIMIT_PER_MINUTE))
        except TypeError, ValueError:
            limit = _DEFAULT_LIMIT_PER_MINUTE
        try:
            window = int(config(f"rate.{self.name}.window", _DEFAULT_WINDOW_SECONDS))
        except TypeError, ValueError:
            window = _DEFAULT_WINDOW_SECONDS
        return max(1, limit), max(1, window)

    @staticmethod
    def _principal(socket: Socket, ip: str) -> str:
        """Who spends the handshake budget: the signed-in account, else the address.

        When ``ws.auth`` runs first (``middleware=["ws.auth", "ws.throttle"]``)
        the socket already carries its user, and an address key would make
        everyone behind one NAT share a single reconnect budget while one
        person on a proxy pool spread over many — the HTTP limiters' rule,
        applied to the upgrade. An anonymous socket keeps the address key.
        """
        try:
            user_fn = getattr(socket, "user", None)
            user = user_fn() if callable(user_fn) else None
        except Exception:
            user = None
        user_id = getattr(user, "id", None)
        if isinstance(user_id, int) and not isinstance(user_id, bool) and user_id > 0:
            return f"user:{user_id}"
        return ip

    @staticmethod
    def _client_ip(socket: Socket) -> str:
        """Resolve client IP with the same trusted-proxy gate the
        HTTP request uses.

        ASGI scope's ``client`` is a ``(host, port)`` tuple — the
        immediate peer. If that peer is in the configured trusted-
        proxy CIDR (``TRUSTED_PROXIES`` env / ``app.TRUSTED_PROXIES``
        config), walk left through ``X-Forwarded-For`` to the first
        non-trusted hop. Otherwise pin to the peer IP — an attacker
        who can set the header but isn't behind a trusted proxy must
        not control their own bucket key.
        """
        scope: dict[str, Any] = socket.scope or {}
        client = scope.get("client") or (None, None)
        peer_ip = client[0] if client and client[0] else ""

        if peer_ip and _is_trusted_proxy(peer_ip):
            # EVERY ``X-Forwarded-For`` line, in order, as the one list RFC 9110
            # §5.3 says repeated lines are. A proxy that adds its own line
            # (HAProxy ``option forwardfor``) leaves the client's line FIRST;
            # reading only that one let the client name its own bucket and
            # never run out of handshakes.
            fwd_header = ",".join(
                v.decode("latin-1", errors="replace")
                for k, v in scope.get("headers", [])
                if k == b"x-forwarded-for"
            )
            if fwd_header:
                # Right-to-left walk picks the closest non-trusted hop.
                for candidate in (h.strip() for h in reversed(fwd_header.split(","))):
                    if not candidate:
                        continue
                    if not _is_trusted_proxy(candidate):
                        return candidate
        return peer_ip or "unknown"

    @staticmethod
    def _path(scope_or_socket: Socket) -> str:
        """The channel a handshake spends from — its ROUTE PATTERN.

        Included in the bucket key so a single public channel can't drain
        another channel's quota. It used to be the raw request path, which
        made every value of a route parameter a bucket of its own: on
        ``/ws/products/@product_id`` one address opened unlimited handshakes
        by counting the id upward. The pattern of the route the conductor
        matched (``socket.route.url``) is one bucket per channel; the raw
        path is the key only for a socket no route was attached to.
        """
        pattern = getattr(getattr(scope_or_socket, "route", None), "url", None)
        if isinstance(pattern, str) and pattern:
            return pattern
        try:
            return str(scope_or_socket.scope.get("path") or "/")
        except Exception:
            return "/"
