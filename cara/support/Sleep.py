"""Sleep — testable sleep facade.

Laravel 10's ``Illuminate\\Support\\Sleep`` parity. A drop-in for
``time.sleep`` / ``asyncio.sleep`` that records every call when
``fake()`` is active, so tests can assert wait behaviour without
actually sleeping::

    # production
    Sleep.for_(250).milliseconds()
    await Sleep.for_(2).async_sleep()
    await Sleep.for_(250).async_sleep("milliseconds")

    # test
    Sleep.fake()
    do_work()
    Sleep.assert_slept_times(3)
    Sleep.assert_slept_for(seconds=2.75)
    Sleep.fake(False)

Implements:

* ``Sleep.for_(n).seconds()`` / ``.milliseconds()`` / ``.microseconds()``
  / ``.minutes()`` — terminal blocking sleeps.
* ``.async_sleep(unit="seconds")`` — terminal awaitable sleep, in the same
  units. It is an alternative to the unit methods, not a step after one:
  they already block and return None.
* Fake mode with sequence assertions and total-elapsed assertions.

All durations normalise to seconds internally so test assertions
can compare regardless of which builder method was used.
"""

from __future__ import annotations

import asyncio
import time
from typing import ClassVar


class Sleep:
    """Fluent, testable wrapper around blocking + async sleeps."""

    __slots__ = ("_duration",)

    # When True, sleeps are recorded into ``_recorded`` instead of
    # actually invoking ``time.sleep`` / ``asyncio.sleep``.
    _faking: ClassVar[bool] = False
    _recorded: ClassVar[list[float]] = []

    # Seconds per unit: the one table both the blocking and the awaitable
    # sleep read, so ``for_(250)`` means the same in either.
    _UNITS: ClassVar[dict[str, float]] = {
        "microseconds": 1 / 1_000_000.0,
        "milliseconds": 1 / 1000.0,
        "seconds": 1.0,
        "minutes": 60.0,
    }

    def __init__(self, duration: float) -> None:
        # In no unit yet: the terminal call names it.
        self._duration = float(duration)

    # ── Builders ────────────────────────────────────────────────────

    @classmethod
    def for_(cls, duration: float) -> Sleep:
        """Start a fluent sleep — call a unit method to terminate."""
        return cls(duration)

    def seconds(self) -> None:
        self._dispatch(self._in_seconds("seconds"))

    def milliseconds(self) -> None:
        self._dispatch(self._in_seconds("milliseconds"))

    def microseconds(self) -> None:
        self._dispatch(self._in_seconds("microseconds"))

    def minutes(self) -> None:
        self._dispatch(self._in_seconds("minutes"))

    async def async_sleep(self, unit: str = "seconds") -> None:
        """Awaitable variant — uses ``asyncio.sleep`` (or fake recorder).

        ``unit`` is one of the unit methods' names; it used to be ignored,
        so ``for_(250).async_sleep()`` meant as milliseconds slept 250 s.
        """
        seconds = self._in_seconds(unit)
        if Sleep._faking:
            Sleep._recorded.append(seconds)
            return
        await asyncio.sleep(seconds)

    def _in_seconds(self, unit: str) -> float:
        try:
            return self._duration * Sleep._UNITS[unit]
        except KeyError:
            raise ValueError(
                f"Unknown sleep unit {unit!r}; use one of {', '.join(Sleep._UNITS)}"
            ) from None

    # ── Dispatch ───────────────────────────────────────────────────

    @staticmethod
    def _dispatch(seconds: float) -> None:
        if Sleep._faking:
            Sleep._recorded.append(seconds)
            return
        time.sleep(seconds)

    # ── Test helpers ───────────────────────────────────────────────

    @classmethod
    def fake(cls, value: bool = True) -> None:
        """Enable / disable recording mode. Resets the recorded log."""
        cls._faking = value
        cls._recorded = []

    @classmethod
    def assert_slept_times(cls, expected: int) -> None:
        actual = len(cls._recorded)
        if actual != expected:
            raise AssertionError(
                f"Expected {expected} sleeps, got {actual}: {cls._recorded}"
            )

    @classmethod
    def assert_slept_for(cls, *, seconds: float | None = None) -> None:
        """Assert total recorded sleep time matches ``seconds`` (with epsilon)."""
        if seconds is None:
            return
        total = sum(cls._recorded)
        if abs(total - seconds) > 1e-9:
            raise AssertionError(
                f"Expected total sleep {seconds}s, got {total}s: {cls._recorded}"
            )

    @classmethod
    def assert_never_slept(cls) -> None:
        if cls._recorded:
            raise AssertionError(f"Expected no sleeps, got: {cls._recorded}")

    @classmethod
    def recorded(cls) -> list[float]:
        """Return a copy of recorded sleep durations (in seconds)."""
        return list(cls._recorded)


__all__ = ["Sleep"]
