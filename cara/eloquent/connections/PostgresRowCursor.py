"""The cursor every ``PostgresConnection`` statement runs on: rows as plain
``dict`` objects, column name to value.

psycopg2's ``RealDictCursor`` builds each row in Python, one ``__setitem__``
call per column (``RealDictRow``): a page read of 500 rows by 26 columns is
13,000 interpreter calls, and in a planner's lock hold that was 18 ms of
every turn (``tests/test_perf_ledger_write_path_postgres.py``). Here the
driver hands back its tuples and each row is one ``dict(zip(...))``, built in
C: the same mapping (a later column of a repeated name wins, as it did there)
in about a quarter of the time.

A ``json`` / ``jsonb`` value is decoded as the driver decodes it, except that
a JSON *string* comes back as ``JsonStringValue``: decoded, it is a Python
``str`` like the JSON text ``JsonCast`` reads elsewhere, and only its type
says it must not be parsed again.

Imported only by ``PostgresConnection.set_cursor``: psycopg2 is an optional
dependency of the framework.
"""

from __future__ import annotations

import json
from typing import Any

from psycopg2.extensions import cursor as _Cursor
from psycopg2.extensions import new_array_type, new_type, register_type

from ..casts.JsonStringValue import JsonStringValue


def _json_value(text: str | None, _cursor: Any) -> Any:
    if text is None:
        return None
    value = json.loads(text)
    return JsonStringValue(value) if isinstance(value, str) else value


#: (type, array type) of ``json`` (OID 114, array 199) and ``jsonb`` (3802, 3807).
_JSON = new_type((114,), "JSON", _json_value)
_JSONB = new_type((3802,), "JSONB", _json_value)
_JSON_TYPES = (
    _JSON,
    new_array_type((199,), "JSONARRAY", _JSON),
    _JSONB,
    new_array_type((3807,), "JSONBARRAY", _JSONB),
)


class PostgresRowCursor(_Cursor):
    """A psycopg2 cursor whose fetches return ``dict`` rows."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        for json_type in _JSON_TYPES:
            register_type(json_type, self)

    def _names(self) -> list[str]:
        return [column.name for column in self.description]

    def fetchone(self) -> dict[str, Any] | None:
        row = super().fetchone()
        return None if row is None else dict(zip(self._names(), row, strict=True))

    def fetchmany(self, size: int | None = None) -> list[dict[str, Any]]:
        rows = super().fetchmany() if size is None else super().fetchmany(size)
        return self._rows(rows)

    def fetchall(self) -> list[dict[str, Any]]:
        return self._rows(super().fetchall())

    def __iter__(self):
        # The driver's own iterator is the cursor itself (``next`` on it is
        # the C fetch): ``for row in`` it would come back here.
        rows = super().__iter__()
        names = None
        while True:
            try:
                row = next(rows)
            except StopIteration:
                return
            if names is None:
                names = self._names()
            yield dict(zip(names, row, strict=True))

    def _rows(self, rows: list[tuple]) -> list[dict[str, Any]]:
        if not rows:
            return []
        names = self._names()
        return [dict(zip(names, row, strict=True)) for row in rows]


__all__ = ["PostgresRowCursor"]
