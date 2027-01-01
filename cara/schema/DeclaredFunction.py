"""A declared function, spelled by the server."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class DeclaredFunction:
    """One declared function as the server spells it (a ``pg_temp`` probe).

    ``shape`` and ``arguments`` are None when the server refused to build the
    declaration: then only its body can be compared, and no overload of its
    name can be called undeclared.

    ``unbuildable`` is the server's own sentence where the declaration cannot
    stand in the database as it is (it names a type or a table this same plan
    creates). The database does not have this function, for it could not have
    built it. A live one of the name is the one it takes the place of, or an
    overload another declaration accounts for.
    """

    name: str
    shape: str | None = None
    arguments: str | None = None
    #: Whether ``CREATE OR REPLACE`` turns the live overload of the same
    #: arguments into this one, and whether it turns this one back.
    replaces: bool = True
    restores: bool = True
    unbuildable: str | None = None


__all__ = ["DeclaredFunction"]
