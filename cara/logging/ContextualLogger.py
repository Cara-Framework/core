"""Canonical definition of ``ContextualLogger``."""

from __future__ import annotations

from typing import Any

from cara.logging.contracts import LoggerContract


class ContextualLogger:
    """Scoped logger that appends context tags to every message.

    The bound context travels as the logger's own ``context=``, never glued
    onto the template: the template is the code's text (never escaped, ``%``
    interpolated), while a context value is data (a job's ``corr`` can be a
    client's ``X-Request-ID``). ``Logger._log`` writes it as ``[k=v]`` after
    the message, control characters escaped, the one path every context
    value takes. A call's own ``context=`` adds to the bound one.
    """

    __slots__ = ("_parent", "_context")

    def __init__(self, parent: LoggerContract, context: dict) -> None:
        self._parent = parent
        self._context = context

    def _kw(self, kw: dict[str, Any]) -> dict[str, Any]:
        if self._context:
            kw["context"] = {**self._context, **(kw.get("context") or {})}
        return kw

    def debug(self, message: str, *a: Any, **kw: Any) -> None:
        self._parent.debug(message, *a, **self._kw(kw))

    def info(self, message: str, *a: Any, **kw: Any) -> None:
        self._parent.info(message, *a, **self._kw(kw))

    def warning(self, message: str, *a: Any, **kw: Any) -> None:
        self._parent.warning(message, *a, **self._kw(kw))

    def error(self, message: str, *a: Any, **kw: Any) -> None:
        self._parent.error(message, *a, **self._kw(kw))

    def critical(self, message: str, *a: Any, **kw: Any) -> None:
        self._parent.critical(message, *a, **self._kw(kw))

    def exception(self, message: str, *a: Any, **kw: Any) -> None:
        self._parent.exception(message, *a, **self._kw(kw))
