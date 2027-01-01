"""One object an ``__indexes__`` entry creates."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Creation:
    """One object an entry's ``up`` creates."""

    kind: str
    #: The stored name (:func:`stored_name`: cut to 63 bytes).
    name: str
    #: Where in the ``up`` its CREATE (or ADD) begins.
    start: int
    #: The value a ``statistics`` entry sets.
    target: int | None = None

    @property
    def object_name(self) -> str:
        """As :meth:`LiveSchema.objects_on` spells it: kind-qualified where the
        object does not live in the per-table namespace."""
        if self.kind == "statistics":
            return f"statistics:{self.name}={self.target}"
        if self.kind in ("extension", "column", "statistics_object"):
            return f"{self.kind}:{self.name}"
        return self.name


__all__ = ["Creation"]
