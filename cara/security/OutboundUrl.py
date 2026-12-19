"""One fail-closed gate for every URL the app opens a socket to.

Any URL that reaches an outbound request and did not come from the
operator is an SSRF primitive: a stored webhook endpoint, a scraped
image, a push subscription, a tenant-configured callback. Pointed at
``169.254.169.254`` (the AWS/GCP/Azure metadata address),
``127.0.0.1:<admin-port>`` or an RFC-1918 host, the request pivots the
worker against its own internal network.

The gate has four layers, each of which has been the hole in a real
audit:

1. **Structural** — scheme allowlist (``file://`` reads the filesystem,
   ``gopher://`` injects into Redis), no userinfo, no fragment, port
   allowlist, no control characters, optional IP-literal refusal.
2. **Address classification** — :func:`is_non_public_address` treats
   anything not globally routable as unsafe, and unwraps the forms that
   defeat naive checks: IPv4-mapped IPv6 (``::ffff:127.0.0.1``), 6to4
   (``2002::/16``), and the historical IPv4 obfuscations libc still
   resolves (``2130706433``, ``0x7f000001``, ``0177.0.0.1``).
3. **Full DNS sweep** — every ``getaddrinfo`` answer must be public. A
   single-lookup check is defeated by DNS rebinding, where the resolver
   hands back a public address first and a private one next.
4. **Connect-time pinning** — :func:`resolve_outbound_url` returns the
   validated answers so the caller connects to a checked IP rather than
   re-resolving (the pre-flight/connect race).

Async callers must use the ``_async`` variants: ``getaddrinfo`` has no
timeout and inherits the system resolver's full retry schedule, so a
black-hole resolver would stall the event loop for tens of seconds.

Every failure path — parse error, DNS failure, malformed answer — is a
rejection. Default-deny is the point. A failed LOOKUP is a rejection of
its own type (:class:`OutboundUrlLookupFailed`): the destination was not
judged, so a caller that keeps state about it must not retire it.
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
from collections.abc import Callable, Iterable
from urllib.parse import urlsplit

from cara.context import ExecutionContext
from cara.security.OutboundUrlLookupFailed import OutboundUrlLookupFailed
from cara.security.UnsafeOutboundUrl import UnsafeOutboundUrl

#: Per-call DNS budget for the async variants. ``getaddrinfo`` has no
#: built-in timeout (glibc default: 5s × 2 attempts × N resolvers), and
#: 3s is ample for any real DNS hop.
DNS_RESOLUTION_TIMEOUT_SECONDS = 3

_Address = ipaddress.IPv4Address | ipaddress.IPv6Address

#: RFC 6052's well-known NAT64 prefix: the low 32 bits are the IPv4 a gateway
#: would reach, so the address is exactly as public as that IPv4.
_NAT64_PREFIX = ipaddress.ip_network("64:ff9b::/96")
#: IPv4-compatible (deprecated by RFC 4291) and SIIT IPv4-translated (RFC 6145)
#: ranges. ``is_global`` calls both public; no public host is addressed by them.
_RETIRED_IPV4_EMBEDDINGS = (
    ipaddress.ip_network("::/96"),
    ipaddress.ip_network("::ffff:0:0:0/96"),
)

#: Hostnames that reach the loopback interface without ever touching a
#: resolver, so a structural (DNS-free) gate must reject them by name.
LOOPBACK_HOSTNAMES = frozenset(
    {"localhost", "localhost.localdomain", "ip6-localhost", "ip6-loopback"}
)


def decode_obfuscated_ipv4(host: str) -> ipaddress.IPv4Address | None:
    """Decode the IPv4 forms libc resolves but ``ip_address`` rejects.

    Returns ``None`` when ``host`` is not number-shaped at all (i.e. it
    is a real DNS hostname). Handles the single decimal integer
    (``2130706433``), single hex (``0x7f000001``), dotted octets with
    octal/hex bases (``0177.0.0.1``) and the bare ``0``.
    """
    if not host or any(char in host for char in "/?#"):
        return None

    if "." not in host:
        try:
            packed = int(host, 0)
        except ValueError:
            return None
        if 0 <= packed <= 0xFFFFFFFF:
            try:
                return ipaddress.IPv4Address(packed)
            except ValueError, ipaddress.AddressValueError:
                return None
        return None

    octets = host.split(".")
    if len(octets) != 4:
        return None
    packed = 0
    for octet in octets:
        if not octet:
            return None
        try:
            # ``int(x, 0)`` rejects a bare leading zero (``0177``), which is
            # exactly the octal form libc's inet_aton accepts — so the octal
            # base is applied explicitly rather than auto-detected.
            if octet.startswith(("0x", "0X", "0o", "0O")):
                value = int(octet, 0)
            elif len(octet) > 1 and octet.startswith("0"):
                value = int(octet, 8)
            else:
                value = int(octet)
        except ValueError:
            return None
        if not 0 <= value <= 255:
            return None
        packed = (packed << 8) | value
    try:
        return ipaddress.IPv4Address(packed)
    except ValueError, ipaddress.AddressValueError:
        return None


def _unwrap(ip: _Address) -> _Address:
    """Follow IPv4-mapped, 6to4 and NAT64 IPv6 forms down to their IPv4."""
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None:
            return ip.ipv4_mapped
        if ip.sixtofour is not None:
            return ip.sixtofour
        if ip in _NAT64_PREFIX:
            return ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
    return ip


def is_non_public_address(addr: str | _Address) -> bool:
    """True unless ``addr`` is a globally routable unicast address.

    ``is_global`` already excludes loopback, RFC-1918, link-local
    (including the metadata address ``169.254.169.254``), unique-local
    ``fc00::/7``, CGNAT ``100.64.0.0/10``, reserved and unspecified
    ranges; multicast is refused explicitly because a multicast
    destination is never a legitimate outbound HTTP target. A value that
    does not parse as an address is unsafe — the caller resolved DNS, so
    a non-address here is a contract bug and must fail closed.
    """
    if isinstance(addr, str):
        raw = addr.split("%", 1)[0]  # strip an IPv6 zone id (fe80::1%eth0)
        try:
            ip: _Address = ipaddress.ip_address(raw)
        except ValueError:
            decoded = decode_obfuscated_ipv4(raw)
            if decoded is None:
                return True
            ip = decoded
    else:
        ip = addr
    ip = _unwrap(ip)
    if isinstance(ip, ipaddress.IPv6Address) and any(
        ip in network for network in _RETIRED_IPV4_EMBEDDINGS
    ):
        return True
    return not ip.is_global or ip.is_multicast


def parse_host_allowlist(value: str | Iterable[str] | None) -> tuple[str, ...]:
    """Normalize exact/wildcard hostnames into a policy tuple.

    A ``*.example.com`` token permits subdomains but NOT the apex.
    Schemes, paths, ports, bare ``*`` and loopback-ish names are invalid
    entries and are dropped rather than broadening the policy; a policy read
    from configuration must name them first
    (:func:`unreadable_host_allowlist_tokens`), because dropping them
    NARROWS the policy without a word. Returns ``()`` for an empty input —
    the caller decides whether an empty allowlist means "no restriction" or
    "deny everything".
    """
    normalized = [
        entry
        for entry in (_allowlist_entry(token) for token in _allowlist_tokens(value))
        if entry is not None
    ]
    return tuple(dict.fromkeys(normalized))


def unreadable_host_allowlist_tokens(
    value: str | Iterable[str] | None,
) -> tuple[str, ...]:
    """The tokens :func:`parse_host_allowlist` would drop, as written.

    A configured ``https://fcm.googleapis.com`` or ``host:443`` is not a
    host the operator chose to forbid; it is a typo. Read silently, it
    shrinks the policy, and a gate that then refuses every host reads as
    "this destination is unsafe". Configuration loaders refuse to boot on
    a non-empty answer.
    """
    return tuple(
        token.strip()
        for token in _allowlist_tokens(value)
        if token.strip() and _allowlist_entry(token) is None
    )


def _allowlist_tokens(value: str | Iterable[str] | None) -> tuple[str, ...]:
    if value is None:
        return ()
    candidates = value.split(",") if isinstance(value, str) else (value or ())
    return tuple(str(candidate or "") for candidate in candidates)


def _allowlist_entry(candidate: str) -> str | None:
    """One normalized policy entry, or ``None`` when the token is not one.

    An empty token (``a,,b``, a trailing comma) is ``None`` too; only
    :func:`unreadable_host_allowlist_tokens` tells it apart.
    """
    token = candidate.strip().lower().rstrip(".")
    wildcard = token.startswith("*.")
    base = token[2:] if wildcard else token
    if (
        not base
        or token == "*"
        or "://" in token
        or "/" in token
        or ":" in token
        or "*" in base
        or base in LOOPBACK_HOSTNAMES
        or base.endswith((".localhost", ".local", ".internal"))
    ):
        return None
    try:
        base = base.encode("idna").decode("ascii")
    except UnicodeError:
        return None
    return f"*.{base}" if wildcard else base


def host_matches_allowlist(host: str, allowlist: Iterable[str]) -> bool:
    """True when ``host`` matches an exact or wildcard policy entry."""
    return any(
        host.endswith(pattern[1:]) and host != pattern[2:]
        if pattern.startswith("*.")
        else host == pattern
        for pattern in allowlist
    )


class _LookupFailedReason(str):
    """A rejection reason given because the resolver failed, not because
    of what it answered. The text is the ordinary DNS-sweep sentence; the
    type is what :func:`assert_outbound_url_safe` turns into
    :class:`OutboundUrlLookupFailed`."""

    lookup_error: OSError

    def __new__(cls, text: str, lookup_error: OSError) -> _LookupFailedReason:
        reason = super().__new__(cls, text)
        reason.lookup_error = lookup_error
        return reason


def outbound_url_reason(
    url: object,
    *,
    allowed_schemes: Iterable[str] = ("https",),
    allowed_ports: Iterable[int] | None = None,
    allow_ip_literals: bool = False,
    allow_userinfo: bool = False,
    allow_fragment: bool = True,
    allow_non_public: bool = False,
    host_allowlist: Iterable[str] | None = None,
    resolver: Callable[..., list[tuple]] | None = None,
    resolve_dns: bool = True,
    max_length: int = 2048,
) -> str | None:
    """Return ``None`` when the URL is safe, else a short reason.

    The reason strings are safe to show the user who supplied the URL:
    they echo only that user's own input, never what the resolver
    answered. Callers that need a typed failure use
    :func:`assert_outbound_url_safe`; a reason given because the resolver
    failed reads the same but is the private ``_LookupFailedReason`` type,
    which that function raises as :class:`OutboundUrlLookupFailed`.
    ``allow_non_public`` is the local-development escape hatch — it skips
    the address checks only, never the structural ones.
    """
    raw = str(url or "").strip()
    if not raw:
        return "url is empty"
    if len(raw) > int(max_length):
        return "url is too long"
    if "\\" in raw or any(ord(char) < 0x20 or ord(char) == 0x7F for char in raw):
        return "url contains control characters"

    try:
        parsed = urlsplit(raw)
        port = parsed.port
    except ValueError as exc:
        return f"url parse failed: {type(exc).__name__}"

    schemes = {str(scheme).lower() for scheme in allowed_schemes}
    if parsed.scheme.lower() not in schemes:
        # Name the allowed set: the reason reaches operator-facing copy,
        # and "not allowed" alone leaves the reader to guess the fix.
        return (
            f"scheme not allowed: {parsed.scheme!r} "
            f"(allowed: {', '.join(sorted(schemes))})"
        )
    if not parsed.hostname:
        return "url missing hostname"
    if not allow_userinfo and (
        parsed.username is not None or parsed.password is not None
    ):
        return "url must not contain userinfo"
    if not allow_fragment and parsed.fragment:
        return "url must not contain a fragment"
    if (
        allowed_ports is not None
        and port is not None
        and port not in {int(value) for value in allowed_ports}
    ):
        return f"port not allowed: {port}"

    host = parsed.hostname.rstrip(".").lower()
    try:
        host = host.encode("idna").decode("ascii")
    except UnicodeError:
        return "hostname is invalid"

    is_literal = True
    try:
        ipaddress.ip_address(host)
    except ValueError:
        is_literal = False
    if is_literal and not allow_ip_literals:
        return "url must use a hostname, not an IP literal"

    if host_allowlist is not None and not host_matches_allowlist(host, host_allowlist):
        return f"host not in allowlist: {host}"

    if allow_non_public:
        return None

    if host in LOOPBACK_HOSTNAMES:
        return f"loopback hostname: {host}"

    if is_literal:
        return None if not is_non_public_address(host) else f"non-public target: {host}"

    # A hostname that is really an obfuscated IPv4 literal never reaches
    # the resolver in some stacks; classify it before the DNS sweep.
    decoded = decode_obfuscated_ipv4(host)
    if decoded is not None:
        if not allow_ip_literals:
            return "url must use a hostname, not an IP literal"
        if is_non_public_address(decoded):
            return f"non-public target: {host}"
        return None

    if not resolve_dns:
        return None

    # Every DNS-sweep failure — lookup error, empty answer, a non-public
    # answer — returns the SAME reason. The reason reaches the user who
    # typed the URL, and naming the private address it resolved to (or
    # telling "does not exist" apart from "exists internally") turns the
    # gate into an oracle for the deployment's internal DNS.
    rejected = f"hostname {host} does not resolve to a public address"

    # Resolved at CALL time, never bound as a default: a module-level
    # default would freeze the resolver at import and silently ignore any
    # later replacement (a test double, a green-thread monkeypatch).
    resolve = resolver if resolver is not None else socket.getaddrinfo
    try:
        answers = resolve(host, None, type=socket.SOCK_STREAM)
    except UnicodeError:
        return rejected
    except OSError as exc:
        # The resolver did not answer (``EAI_AGAIN`` while the network
        # restarts, a black-holed upstream): nothing was judged. Same words,
        # its own type, so a caller keeping state can tell an outage from a
        # verdict.
        return _LookupFailedReason(rejected, exc)

    seen = False
    for answer in answers or []:
        sockaddr = answer[4] if len(answer) > 4 else None
        if not sockaddr:
            continue
        seen = True
        if is_non_public_address(str(sockaddr[0])):
            return rejected
    return None if seen else rejected


async def outbound_url_reason_async(
    url: object,
    *,
    dns_timeout: float = DNS_RESOLUTION_TIMEOUT_SECONDS,
    **kwargs,
) -> str | None:
    """:func:`outbound_url_reason` with a bounded DNS budget.

    ``getaddrinfo`` blocks; a hostile or black-hole resolver would hold
    the event loop for the system DNS timeout. Runs the gate in a worker
    thread and caps the wall clock, surfacing a rejection on timeout.
    """

    def _check() -> str | None:
        return outbound_url_reason(url, **kwargs)

    try:
        return await asyncio.wait_for(
            ExecutionContext.run_in_thread(_check), timeout=float(dns_timeout)
        )
    except TimeoutError as exc:
        return _LookupFailedReason(f"dns resolution timed out after {dns_timeout}s", exc)


def assert_outbound_url_safe(url: object, *, label: str = "url", **kwargs) -> None:
    """Raise :class:`UnsafeOutboundUrl` when the URL fails the gate, and
    its :class:`OutboundUrlLookupFailed` subtype when the resolver failed."""
    _raise_for(outbound_url_reason(url, **kwargs), label)


async def assert_outbound_url_safe_async(
    url: object, *, label: str = "url", **kwargs
) -> None:
    """Async :func:`assert_outbound_url_safe` with a bounded DNS budget."""
    _raise_for(await outbound_url_reason_async(url, **kwargs), label)


def _raise_for(reason: str | None, label: str) -> None:
    if reason is None:
        return
    if isinstance(reason, _LookupFailedReason):
        raise OutboundUrlLookupFailed(f"{label}: {reason}") from reason.lookup_error
    raise UnsafeOutboundUrl(f"{label}: {reason}")


def resolve_outbound_url(
    url: object,
    *,
    label: str = "url",
    port: int = 443,
    resolver: Callable[..., list[tuple]] | None = None,
    **kwargs,
) -> tuple[str, str, tuple[str, ...]]:
    """Validate and return ``(url, host, addresses)`` for connect-time pinning.

    Validating and then re-resolving at connect time is a race an
    attacker controls; the returned addresses are the ones that passed,
    and the caller connects to one of THOSE.
    """
    assert_outbound_url_safe(url, label=label, resolver=resolver, **kwargs)

    raw = str(url or "").strip()
    host = (urlsplit(raw).hostname or "").rstrip(".").lower()
    # The sweep's own sentence, for the same reason it has one: a caller that
    # skips the sweep (``resolve_dns=False``, one lookup per call) must not
    # turn this lookup into an oracle telling "does not exist" from "exists
    # internally".
    rejected = (
        f"{label}: hostname {host.encode('idna').decode('ascii')} "
        "does not resolve to a public address"
    )
    resolve = resolver if resolver is not None else socket.getaddrinfo
    try:
        answers = resolve(host, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise OutboundUrlLookupFailed(rejected) from exc

    addresses = {
        str(answer[4][0]).split("%", 1)[0]
        for answer in answers or []
        if len(answer) > 4 and answer[4]
    }
    if not addresses or any(is_non_public_address(address) for address in addresses):
        raise UnsafeOutboundUrl(rejected)
    return raw, host, tuple(sorted(addresses))


__all__ = [
    "DNS_RESOLUTION_TIMEOUT_SECONDS",
    "LOOPBACK_HOSTNAMES",
    "assert_outbound_url_safe",
    "assert_outbound_url_safe_async",
    "decode_obfuscated_ipv4",
    "host_matches_allowlist",
    "is_non_public_address",
    "outbound_url_reason",
    "outbound_url_reason_async",
    "parse_host_allowlist",
    "resolve_outbound_url",
    "unreadable_host_allowlist_tokens",
]
