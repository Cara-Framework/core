"""Log text: how a value from outside the code is written into a log line.

A log line is one line. Every value a call site hands the logger
(``Log.warning("%s: %s", type(exc).__name__, exc)``) may come from a
request: per the ASGI spec ``scope["path"]`` is URL-DECODED, so
``/foo%0Abar`` arrives with a real newline and ``%1B`` with a real ESC,
and an exception that quotes the path (``No route matches path '...'``)
carries them on. Written raw, a newline splits one entry in two (the
attacker plants a forged "signed in" line under their own request) and
ESC sequences act on the terminal that tails the log (``\\x1b[2K``
erases the line before, ``\\x1b[31m`` recolours what follows).

Every C0 (``\\x00..\\x1f``), DEL (``\\x7f``) and C1 (``\\x80..\\x9f``)
character of a VALUE is therefore written as its ``%XX`` form: still
readable as "an encoded control char", unable to break the line or reach
the terminal. Non-control Unicode passes unchanged. The TEMPLATE is the
code's own text and is never escaped: it carries the deliberate colour
codes and line breaks of the access log and the banners.
"""

from __future__ import annotations

import re
from numbers import Number
from typing import Any

# One character class rather than a per-character loop: this runs over
# every argument of every written log line, and almost none contains a
# control character, which the regex answers in one C-level scan.
_CONTROL_CHARS = re.compile(r"[\x00-\x1f\x7f-\x9f]")


def _percent_encode(match: re.Match[str]) -> str:
    return f"%{ord(match.group()):02X}"


def escape_log_controls(value: str) -> str:
    """Return ``value`` with C0/DEL/C1 control characters ``%XX``-encoded."""
    if not value:
        return value
    return _CONTROL_CHARS.sub(_percent_encode, value)


class _LoggedValue:
    """A log argument whose ``str`` and ``repr`` come out escaped.

    Wrapping instead of converting keeps ``%s``, ``%r`` and ``%.20s``
    rendering exactly as before for any object (an exception, a dict, a
    model); only control characters in the produced text change.
    """

    __slots__ = ("_value",)

    def __init__(self, value: Any) -> None:
        self._value = value

    def __str__(self) -> str:
        return escape_log_controls(str(self._value))

    def __repr__(self) -> str:
        return escape_log_controls(repr(self._value))


def _loggable(value: Any) -> Any:
    # Numbers render without control characters and must stay numbers so
    # ``%d`` / ``%.2f`` placeholders keep formatting them.
    if isinstance(value, Number):
        return value
    return _LoggedValue(value)


def format_log_message(message: str, args: tuple[Any, ...]) -> str:
    """Apply printf-style ``%`` interpolation of ``args`` into ``message``.

    ``Log.error("failed: %s", exc)`` renders ``failed: <exc>`` with the
    control characters of ``exc`` escaped. On a placeholder/argument
    mismatch (or a message with no placeholders) the escaped arguments are
    appended, so no datum is lost and a logging call never raises.
    """
    if not args:
        return message
    values = tuple(_loggable(arg) for arg in args)
    try:
        return message % values
    except TypeError, ValueError:
        return f"{message} {' '.join(str(value) for value in values)}"
