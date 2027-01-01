"""The statements one PostgreSQL session keeps prepared (``DB.select_prepared``).

psycopg2 sends every statement as text, so PostgreSQL parses and plans it each
time. For most that is a fraction of a millisecond; a statement of a hundred
joins can take ten times longer to plan than to run. Such a statement is kept
in the session (``PREPARE``) and run by name (``EXECUTE``).

* THE TEXT is the statement with every plain binding written in as a literal
  and every :class:`~cara.eloquent.Parameter.Parameter` left as ``$n``: the
  same text is the same statement.
* PREPARED THE SECOND TIME. A plan is memory of the session that holds it
  (megabytes for a large statement) for as long as the session lives, so the
  first run of a text is an ordinary statement, and the session that meets it
  again keeps it. At most :data:`PREPARED_KEPT` are kept, the least recently run let go.
* ONE GENERIC PLAN. Left to itself, PostgreSQL plans the first five runs of a
  prepared statement anew. ``plan_cache_mode`` is set for the one ``EXECUTE``
  and handed back at once: PL/pgSQL functions read it too, and theirs is not
  this module's to decide.

A prepared statement belongs to the SESSION: it outlives the transaction that
made it, rolled back or not, and PostgreSQL plans it again by itself when the
statistics or the shape of a table it reads moved. That is why the state is
kept per driver connection, and why a transaction pooler (which hands each
transaction another session) must not stand between.
"""

from __future__ import annotations

import hashlib
import re
from collections import OrderedDict
from collections.abc import Sequence
from typing import Any
from weakref import WeakKeyDictionary

from ..Parameter import Parameter

#: The statements a session keeps prepared at once.
PREPARED_KEPT = 2
#: The texts a session remembers having run once.
_REMEMBERED = 16
_PLACEHOLDER = re.compile(r"%s|%%")
_GENERIC = "SET LOCAL plan_cache_mode = force_generic_plan; "
_AS_CONFIGURED = "SET LOCAL plan_cache_mode TO DEFAULT"


def split_parameters(
    sql: str, bindings: Sequence[Any]
) -> tuple[str, list[Any], list[Parameter]]:
    """``sql`` with each :class:`Parameter` placeholder as ``$n``, the plain
    bindings that are left, and the parameters in the order of their numbers."""
    values = iter(bindings)
    plain: list[Any] = []
    parameters: list[Parameter] = []
    numbers: dict[int, int] = {}

    def placed(match: re.Match[str]) -> str:
        if match.group(0) == "%%":
            return "%%"
        value = next(values)
        if not isinstance(value, Parameter):
            plain.append(value)
            return "%s"
        if id(value) not in numbers:
            parameters.append(value)
            numbers[id(value)] = len(parameters)
        return f"${numbers[id(value)]}"

    return _PLACEHOLDER.sub(placed, sql), plain, parameters


class PreparedStatements:
    """What one session ran once, and what it keeps prepared."""

    _sessions: WeakKeyDictionary = WeakKeyDictionary()

    def __init__(self) -> None:
        self._met: OrderedDict[str, None] = OrderedDict()
        self._kept: OrderedDict[str, None] = OrderedDict()

    @classmethod
    def of(cls, session: Any) -> PreparedStatements:
        """The statements of driver connection ``session``."""
        found = cls._sessions.get(session)
        if found is None:
            found = cls._sessions[session] = cls()
        return found

    def run(self, connection: Any, query: str, bindings: Sequence[Any]) -> None:
        """Run ``query`` on ``connection``'s cursor, by name once it is known."""
        text, plain, parameters = split_parameters(query, bindings)
        # The driver writes the literals, exactly as it would for the statement.
        written = (
            connection._cursor.mogrify(text, plain).decode("utf-8")
            if plain
            else text.replace("%%", "%")
        )
        types = ", ".join(parameter.type for parameter in parameters)
        digest = hashlib.sha1(f"{types};{written}".encode(), usedforsecurity=False)
        name = f"cara_{digest.hexdigest()[:24]}"
        if name not in self._kept:
            if name not in self._met:
                self._remember(name)
                connection.statement(query, bindings)
                return
            self._keep(connection, name, types, written)
        self._kept.move_to_end(name)
        arguments = ", ".join(["%s"] * len(parameters))
        connection.statement(
            f"{_GENERIC}EXECUTE {name}" + (f"({arguments})" if parameters else ""),
            [parameter.value for parameter in parameters],
        )
        if connection.get_transaction_level() < 1:
            return  # ``SET LOCAL`` ended with the statement's own transaction
        # On a cursor of its own: the result of the statement is on the first.
        with connection._connection.cursor() as cursor:
            cursor.execute(_AS_CONFIGURED)

    def _remember(self, name: str) -> None:
        self._met[name] = None
        while len(self._met) > _REMEMBERED:
            self._met.popitem(last=False)

    def _keep(self, connection: Any, name: str, types: str, written: str) -> None:
        connection.statement(
            f"PREPARE {name}" + (f" ({types})" if types else "") + f" AS {written}"
        )
        self._kept[name] = None
        self._met.pop(name, None)
        while len(self._kept) > PREPARED_KEPT:
            oldest, _ = self._kept.popitem(last=False)
            connection.statement(f"DEALLOCATE {oldest}")


__all__ = ["PREPARED_KEPT", "PreparedStatements", "split_parameters"]
