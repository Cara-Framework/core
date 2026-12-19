"""Typed outcome for an outbound URL whose DNS lookup did not answer."""

from __future__ import annotations

from cara.security.UnsafeOutboundUrl import UnsafeOutboundUrl


class OutboundUrlLookupFailed(UnsafeOutboundUrl):
    """The resolver failed, so the destination was not judged at all.

    Still an :class:`UnsafeOutboundUrl`: nothing may be opened to a host
    whose answers were never checked, and every caller that refuses on the
    parent keeps refusing. A caller that keeps state about the destination
    (a push subscription, a stored store address) catches THIS class first:
    a resolver outage (``EAI_AGAIN``, a Docker DNS restart) says nothing
    about the destination and must never retire it as unsafe.

    The message is the same sentence a non-public answer gets, so a person
    who typed the URL cannot tell "does not exist" from "exists internally".
    The resolver's own error is the ``__cause__``.
    """


__all__ = ["OutboundUrlLookupFailed"]
