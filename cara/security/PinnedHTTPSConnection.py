"""Pinned HTTPS connection to an address the SSRF gate already approved.

Validating a URL and then handing it to an HTTP client re-resolves DNS
at connect time — a race the attacker controls. This module connects to
one of the addresses :func:`~cara.security.OutboundUrl.resolve_outbound_url`
returned, while TLS still verifies (and SNIs) the original hostname.

Every redirect is re-parsed and re-resolved through the same gate, and
content type, advertised size, streamed size and wall-clock time are all
bounded before the bytes reach the caller.
"""

from __future__ import annotations

import http.client
import queue
import socket
import ssl
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from typing import Any
from urllib.parse import urljoin, urlsplit

from cara.security.OutboundUrl import resolve_outbound_url
from cara.security.OutboundUrlLookupFailed import OutboundUrlLookupFailed
from cara.security.UnsafeOutboundUrl import UnsafeOutboundUrl

_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})


def _lookup_before(deadline: float) -> Callable[..., list[tuple]]:
    """``getaddrinfo`` that gives up at ``deadline``.

    ``getaddrinfo`` has no timeout of its own (the system resolver's retry
    schedule runs to tens of seconds), so the lookup runs on a worker
    thread and the caller stops waiting when the budget is spent. The
    thread finishes on the resolver's own schedule; nothing waits for it.
    It is a DAEMON thread, not an executor worker: ``concurrent.futures``
    joins its workers at interpreter exit, so an abandoned lookup held a
    worker or API shutdown open until the resolver gave up.
    The ``TimeoutError`` is an ``OSError``: the gate reads it as a lookup
    that did not answer.
    """

    def resolve(host: str, port: object, **kwargs: object) -> list[tuple]:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("dns lookup deadline exceeded")
        # Read at call time, never bound: tests and green threads replace it.
        lookup = socket.getaddrinfo
        answer: queue.SimpleQueue[tuple[bool, Any]] = queue.SimpleQueue()

        def run() -> None:
            try:
                answer.put((True, lookup(host, port, **kwargs)))
            except BaseException as exc:  # handed to the caller, re-raised there
                answer.put((False, exc))

        threading.Thread(target=run, name="cara-dns", daemon=True).start()
        try:
            ok, value = answer.get(timeout=remaining)
        except queue.Empty:
            raise TimeoutError("dns lookup deadline exceeded") from None
        if ok:
            return value
        raise value

    return resolve


def _time_left(deadline: float, timeout: float) -> float:
    """``timeout`` clamped to what is left before ``deadline``, or raise."""
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("connection deadline exceeded")
    return min(timeout, remaining)


class _DeadlineSSLSocket(ssl.SSLSocket):
    """TLS socket whose every read and write shares one wall-clock deadline.

    A per-operation timeout bounds how long ONE recv may wait, not how long
    the exchange takes: a peer that sends one byte just inside it holds a
    header ``readline`` or a body ``read`` open indefinitely. Once TLS is
    up, every recv, readline and body chunk funnels through ``read`` and
    every ``sendall`` through ``send``, so clamping each to the time left
    bounds the whole exchange.
    """

    _deadline: float
    _operation_timeout: float

    def bound(self, *, deadline: float, operation_timeout: float) -> None:
        self._deadline = float(deadline)
        self._operation_timeout = float(operation_timeout)

    def read(self, len=1024, buffer=None):
        self.settimeout(_time_left(self._deadline, self._operation_timeout))
        return super().read(len, buffer)

    def send(self, data, flags=0):
        self.settimeout(_time_left(self._deadline, self._operation_timeout))
        return super().send(data, flags)


class PinnedHTTPSConnection(http.client.HTTPSConnection):
    """HTTPS connection whose TCP peer is one already-validated DNS answer.

    ``deadline`` is an absolute :func:`time.monotonic` instant. Connect,
    TLS handshake and every read and write after it all end by then,
    whatever the peer does; ``connect_timeout`` and ``read_timeout`` only
    bound a single operation inside that budget.
    """

    def __init__(
        self,
        hostname: str,
        address: str,
        *,
        deadline: float,
        port: int = 443,
        connect_timeout: float = 10,
        read_timeout: float = 60,
    ) -> None:
        context = ssl.create_default_context()
        context.sslsocket_class = _DeadlineSSLSocket
        super().__init__(
            hostname,
            port=port,
            timeout=float(connect_timeout),
            context=context,
        )
        self._pinned_address = address
        self._deadline = float(deadline)
        self._read_timeout = float(read_timeout)

    def connect(self) -> None:
        # The destination is an IP literal, so ``create_connection`` performs
        # no attacker-raceable second DNS lookup. TLS still verifies/SNIs the
        # original hostname.
        raw = socket.create_connection(
            (self._pinned_address, self.port),
            timeout=_time_left(self._deadline, self.timeout),
            source_address=self.source_address,
        )
        try:
            sock = self._context.wrap_socket(
                raw, server_hostname=self.host, do_handshake_on_connect=False
            )
        except Exception:
            raw.close()
            raise
        try:
            sock.bound(deadline=self._deadline, operation_timeout=self._read_timeout)
            # The handshake is one bounded call: CPython applies the socket
            # timeout to the whole handshake, not to each record of it.
            sock.settimeout(_time_left(self._deadline, self.timeout))
            sock.do_handshake()
        except Exception:
            sock.close()
            raise
        self.sock = sock


def open_pinned_https(
    url: str,
    hostname: str,
    address: str,
    *,
    deadline: float,
    connect_timeout: float,
    read_timeout: float,
    headers: Mapping[str, str],
):
    """Open a pinned GET; split out so transport behavior is unit-testable."""
    parsed = urlsplit(url)
    target = parsed.path or "/"
    if parsed.query:
        target = f"{target}?{parsed.query}"
    connection = PinnedHTTPSConnection(
        hostname,
        address,
        deadline=deadline,
        connect_timeout=connect_timeout,
        read_timeout=read_timeout,
    )
    try:
        connection.request("GET", target, headers=dict(headers))
        return connection, connection.getresponse()
    except Exception:
        connection.close()
        raise


def download_public_https(
    url: object,
    *,
    max_bytes: int,
    allowed_content_types: Iterable[str],
    user_agent: str,
    deadline_seconds: float,
    label: str = "outbound resource",
    max_redirects: int = 3,
    connect_timeout: float = 10,
    read_timeout: float = 60,
    headers: Mapping[str, str] | None = None,
) -> bytes:
    """Download an untrusted URL through one fail-closed policy.

    ``user_agent`` is required: the framework has no product identity to
    put on the wire, and an anonymous or misattributed agent string is a
    support problem for whoever receives the request.

    ``deadline_seconds`` is required too: it is the wall-clock budget for
    the whole download — every redirect, every address tried, headers and
    body. Per-operation timeouts alone leave the total to the peer, and
    only the caller knows how long its own caller can wait.
    """
    limit = int(max_bytes)
    if limit <= 0:
        raise ValueError("download limit must be positive")
    budget = float(deadline_seconds)
    if budget <= 0:
        raise ValueError("download deadline must be positive")
    deadline = time.monotonic() + budget
    allowed = {
        str(content_type).strip().lower()
        for content_type in allowed_content_types
        if content_type
    }
    if not allowed:
        raise ValueError("at least one content type must be allowed")
    request_headers = {
        "Accept": ", ".join(sorted(allowed)),
        "User-Agent": str(user_agent),
        **dict(headers or {}),
    }

    current = str(url or "").strip()
    for redirect_count in range(int(max_redirects) + 1):
        if time.monotonic() >= deadline:
            raise UnsafeOutboundUrl(f"{label} timed out")
        try:
            # One lookup per hop, inside the budget: the gate's own DNS sweep
            # is skipped (``resolve_dns=False``) because the pinning lookup
            # resolves and judges every answer it returns itself.
            safe_url, hostname, addresses = resolve_outbound_url(
                current,
                label=label,
                allowed_schemes=("https",),
                allowed_ports=(443,),
                resolve_dns=False,
                resolver=_lookup_before(deadline),
            )
        except OutboundUrlLookupFailed as unresolved:
            # ``_lookup_before`` gave up at the deadline: the budget ran out,
            # the same answer a slow connect or a dripped body gets.
            if isinstance(unresolved.__cause__, TimeoutError):
                raise UnsafeOutboundUrl(f"{label} timed out") from None
            raise
        last_connect_error: Exception | None = None
        connection = response = None
        for address in addresses:
            if time.monotonic() >= deadline:
                break
            try:
                connection, response = open_pinned_https(
                    safe_url,
                    hostname,
                    address,
                    deadline=deadline,
                    connect_timeout=connect_timeout,
                    read_timeout=read_timeout,
                    headers=request_headers,
                )
                break
            except Exception as exc:
                last_connect_error = exc
        if response is None or connection is None:
            if time.monotonic() >= deadline:
                raise UnsafeOutboundUrl(f"{label} timed out") from last_connect_error
            raise UnsafeOutboundUrl(
                f"{label} could not be downloaded"
            ) from last_connect_error
        try:
            status = int(response.status)
            if status in _REDIRECT_STATUSES:
                location = response.headers.get("Location")
                if not location:
                    raise ValueError(f"{label} redirect has no Location")
                if redirect_count >= int(max_redirects):
                    raise ValueError(f"{label} redirected too many times")
                current = urljoin(safe_url, str(location))
                continue
            if status != 200:
                raise ValueError(f"{label} download failed ({status})")

            length = response.headers.get("Content-Length")
            if length is not None:
                try:
                    advertised = int(length)
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"{label} returned invalid Content-Length") from exc
                if advertised < 0 or advertised > limit:
                    raise ValueError(f"{label} exceeds the {limit}-byte limit")
            content_type = str(response.headers.get("Content-Type") or "")
            content_type = content_type.split(";", 1)[0].strip().lower()
            if content_type not in allowed:
                raise ValueError(f"{label} returned unsupported content type")

            chunks: list[bytes] = []
            total = 0
            while True:
                try:
                    chunk = response.read(min(1024 * 1024, limit - total + 1))
                except TimeoutError as exc:
                    raise ValueError(f"{label} timed out") from exc
                if not chunk:
                    break
                total += len(chunk)
                if total > limit:
                    raise ValueError(f"{label} exceeds the {limit}-byte limit")
                chunks.append(chunk)
            if not chunks:
                raise ValueError(f"{label} is empty")
            return b"".join(chunks)
        finally:
            response.close()
            connection.close()

    raise ValueError(f"{label} redirected too many times")


__all__ = ["PinnedHTTPSConnection", "download_public_https", "open_pinned_https"]
