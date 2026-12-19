"""
URL Validation Rule for the Cara framework.

This module provides a validation rule that checks if a value is a valid URL.
"""

from __future__ import annotations

import ipaddress
import re
import unicodedata
from typing import Any
from urllib.parse import urlsplit

from cara.validation.MessageFormatter import MessageFormatter
from cara.validation.rules.BaseRule import BaseRule


class URLRule(BaseRule):
    """Validates that a string is a well-formed URL.

    Two refinements over the original pattern:

    * **Punycode IDN TLDs accepted.** Pre-fix the TLD group was
      ``[A-Z]{2,6}`` — no hyphen, max length 6, so every punycode
      TLD (``xn--p1ai`` for ``.рф``, ``xn--80akhbyknj4f`` for ``.бг``,
      ``xn--fiqs8s`` for ``.中国``) failed validation. The TLD now
      uses ``[A-Z0-9-]{2,63}`` matching the domain-label rules.

    * **No trailing newline.** Python's default-mode regex ``$``
      matches end-of-string OR just before a final ``\\n``. A URL
      with a trailing ``\\n`` (a CRLF-injection precursor for any
      downstream ``Location:`` / ``Link:`` header) would otherwise
      slip past. ``fullmatch`` + an explicit control-character
      reject closes the gap.

    * **Nothing invisible, nothing impossible.** Every Unicode control
      (``Cc``: ESC, backspace, DEL, C1) and format (``Cf``: zero-width
      space, bidi overrides, BOM) code point is refused, not only
      CR / LF / NUL: a zero-width space copied along with a carrier
      tracking link passed and travelled to the marketplace as a broken
      link. The port must lie in 0-65535 and a host whose last label is
      numeric must be a real IPv4 address (``999.999.999.999`` used to
      match the domain branch, since no TLD is all digits).

    * **Fragment or query right after the authority.**
      ``https://shop.example.com#reviews`` is the same link as
      ``https://shop.example.com/#reviews`` and passes like it.

    Refused on purpose (decided, not oversights): these URLs travel to
    marketplaces and image fetchers.

    * **Userinfo** (``https://user:pw@host/``): a credential must never
      travel inside a URL.
    * **IPv6 literals** (``https://[::1]/``).
    * **Raw IDN hosts** (``https://bücher.de/``): the punycode form
      (``xn--bcher-kva.de``) passes. The host is matched in ASCII mode, so
      letters that only case-fold to ASCII (Kelvin sign, dotless i, long
      s) are refused as well.
    * **Underscores in host labels.**
    """

    # Unicode general categories that never belong in a URL as typed.
    _INVISIBLE_CATEGORIES = frozenset({"Cc", "Cf"})

    _pattern = re.compile(
        r"^https?://"
        r"(?a:(?:[A-Z0-9](?:[A-Z0-9-]{0,61}[A-Z0-9])?\.)+[A-Z0-9-]{2,63}\.?|"
        r"localhost|"
        r"[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3})"
        r"(?::[0-9]+)?"
        r"(?:/?|[/?#]\S+)$",
        re.IGNORECASE,
    )

    def validate(self, field: str, value: Any, params: dict[str, Any]) -> bool:
        if value is None or not isinstance(value, str):
            return False
        # Control and format characters — newline, carriage return,
        # null, ESC, DEL, zero-width space, bidi overrides — never
        # belong in a URL: CR / LF are CRLF-injection precursors if the
        # value flows into HTTP headers downstream, the invisible ones
        # break the link wherever it is sent. Reject at the input
        # boundary so every caller benefits.
        if any(
            unicodedata.category(char) in self._INVISIBLE_CATEGORIES for char in value
        ):
            return False
        if not self._pattern.fullmatch(value):
            return False
        try:
            # ``.port`` raises ValueError outside 0-65535.
            parts = urlsplit(value)
            parts.port  # noqa: B018
        except ValueError:
            return False
        host = (parts.hostname or "").rstrip(".")
        if host.rsplit(".", 1)[-1].isdigit():
            try:
                ipaddress.IPv4Address(host)
            except ValueError:
                return False
        return True

    def default_message(self, field: str, params: dict[str, Any]) -> str:
        attribute = MessageFormatter.format_attribute_name(field)
        return f"The {attribute.lower()} field must be a valid URL."
