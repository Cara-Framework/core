"""Canonical definition of ``JsonStringValue``."""

from __future__ import annotations


class JsonStringValue(str):
    """A JSON string the database driver already decoded: a value, not JSON text.

    A plain ``str`` reaching ``JsonCast`` is JSON text: its own ``set``
    output, SQLite's TEXT, a caller's ``json.dumps``. Postgres decodes
    ``json`` / ``jsonb`` on read, so the stored JSON string
    ``"2026-10-25T18:00:00Z"`` arrives as the same Python type, and parsing
    it again failed (read as ``None``) or turned ``"123"`` into a number.
    ``PostgresRowCursor`` hands every decoded JSON string over as this type.
    """

    __slots__ = ()
