"""``Parameter`` — a binding that changes from one run of a statement to the next.

``DB.select_prepared`` keeps the plan of a statement whose TEXT comes back. What
the text holds is the caller's call: every plain binding is written into it as a
literal (the planner sees the value: a constant picks its one partition, a
status its statistics), and a ``Parameter`` stays a parameter of the prepared
statement, typed ``type`` (the SQL type its placeholder is read as). The same
object bound twice is one parameter.

Run any other way (``DB.select``), a ``Parameter`` is the value it holds.
"""

from __future__ import annotations

from typing import Any


class Parameter:
    """``value``, sent as a parameter of SQL type ``type``."""

    __slots__ = ("type", "value")

    def __init__(self, value: Any, type: str) -> None:
        self.value = value
        self.type = type

    def __conform__(self, protocol: Any) -> Any:
        """psycopg2's own hook: what an ordinary statement binds."""
        from psycopg2.extensions import (  # local: heavy optional dep
            ISQLQuote,
            adapt,
        )

        return adapt(self.value) if protocol is ISQLQuote else None

    def __repr__(self) -> str:
        return f"Parameter({self.value!r}, {self.type!r})"


__all__ = ["Parameter"]
