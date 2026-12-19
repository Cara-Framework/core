from __future__ import annotations

import contextlib
import re
import sqlite3
from typing import Self

from cara.exceptions import QueryException

from ..Isolation import Isolation
from ..query.grammars import SQLiteGrammar
from ..query.processors import SQLitePostProcessor
from ..schema.platforms import SQLitePlatform
from .BaseConnection import BaseConnection


def regexp(expr, item):
    reg = re.compile(expr)
    return reg.search(item) is not None


class SQLiteConnection(BaseConnection):
    """SQLite Connection class."""

    name = "sqlite"

    _connection = None
    # sqlite3 raises "parameters are of unsupported type" for explicit
    # None parameters — bindingless statements must pass an empty tuple.
    _empty_bindings = ()

    def __init__(
        self,
        host=None,
        database=None,
        user=None,
        port=None,
        password=None,
        prefix=None,
        full_details=None,
        options=None,
        name=None,
    ):
        self.host = host
        if port:
            self.port = int(port)
        else:
            self.port = port
        self.database = database
        self.user = user
        self.password = password
        self.prefix = prefix
        self.full_details = full_details or {}
        self.options = options or {}
        self._cursor = None
        self.transaction_level = 0
        self.open = 0
        if name:
            self.name = name

    def make_connection(self):
        """This sets the connection on the connection class."""

        if self.has_global_connection():
            return self.get_global_connection()

        self._connection = sqlite3.connect(self.database, isolation_level=None)
        self._connection.create_function("REGEXP", 2, regexp)

        self._connection.row_factory = sqlite3.Row

        self.enable_disable_foreign_keys()

        self.open = 1

        return self

    @classmethod
    def get_default_query_grammar(cls):
        return SQLiteGrammar

    @classmethod
    def get_default_platform(cls):
        return SQLitePlatform

    @classmethod
    def get_default_post_processor(cls):
        return SQLitePostProcessor

    def reconnect(self):
        """No-op — SQLite connections are file-backed and always available."""

    def close_connection(self) -> None:
        """Close the handle; the next statement opens a new one.

        The resolver hands every finished transaction's wrapper to
        ``close_connection()`` (``ConnectionResolver._safe_close``). SQLite
        had none, so each transaction ended in a swallowed ``AttributeError``
        logged as "Connection close failed (potential pool leak)".
        """
        if self._connection is not None:
            with contextlib.suppress(OSError, RuntimeError, AttributeError):
                self._connection.close()
        self.open = 0

    def commit(self) -> Self:
        """Commit the current transaction level or release its savepoint."""
        if self.transaction_level <= 0:
            return self
        if self.transaction_level > 1:
            self._connection.execute(f"RELEASE SAVEPOINT sp_{self.transaction_level - 1}")
            self.transaction_level -= 1
            return self
        if self.transaction_level == 1:
            self._connection.commit()
            with contextlib.suppress(OSError, RuntimeError, AttributeError):
                self._connection.close()
            self.open = 0
            self.transaction_level -= 1
        return self

    def begin(self, isolation: Isolation | None = None) -> Self:
        """Begin an outer transaction or a real nested savepoint.

        SQLite transactions are serializable: every ``Isolation`` is met by
        the plain BEGIN, so ``isolation`` changes no statement (the resolver
        has already refused anything that is not an ``Isolation``)."""
        if self.transaction_level > 0:
            self._connection.execute(f"SAVEPOINT sp_{self.transaction_level}")
        else:
            # The outer BEGIN may be a builder connection's first use.
            if not self.open:
                self.make_connection()
            self._connection.execute("BEGIN DEFERRED")
        self.transaction_level += 1
        return self

    def rollback(self) -> Self:
        """Rollback the current transaction level or its savepoint."""
        if self.transaction_level <= 0:
            return self
        if self.transaction_level > 1:
            name = f"sp_{self.transaction_level - 1}"
            self._connection.execute(f"ROLLBACK TO SAVEPOINT {name}")
            self._connection.execute(f"RELEASE SAVEPOINT {name}")
            self.transaction_level -= 1
            return self
        if self.get_transaction_level() == 1:
            self._connection.rollback()
            with contextlib.suppress(OSError, RuntimeError, AttributeError):
                self._connection.close()
            self.open = 0
            self.transaction_level -= 1
        return self

    def get_cursor(self):
        return self._cursor

    def get_transaction_level(self):
        return self.transaction_level

    def query(self, query, bindings=(), results="*"):
        """
        Make the actual query that will reach the database and come back with a result.

        Arguments:
            query {string} -- A string query. This could be a qmarked string or a regular query.
            bindings {tuple} -- A tuple of bindings

        Keyword Arguments:
            results {str|1} -- If the results is equal to an asterisks it will call 'fetchAll'
                    else it will return 'fetchOne' and return a single record. (default: {"*"})

        Returns:
            dict|None -- Returns a dictionary of results or None
        """
        if not self.open:
            self.make_connection()

        try:
            self._cursor = self._connection.cursor()

            if isinstance(query, list):
                for single_query in query:
                    self.statement(single_query)
            else:
                query = query.replace("'?'", "?")
                self.statement(query, bindings)
                if results == 1:
                    result = [dict(row) for row in self._cursor.fetchall()]
                    if result:
                        return result[0]
                else:
                    # ``description`` is None for non-result statements
                    # (UPDATE/DELETE/INSERT without RETURNING) — surface
                    # the affected row count instead of an empty rowset,
                    # mirroring PostgresConnection.
                    if self._cursor.description is None:
                        return max(self._cursor.rowcount, 0)
                    return [dict(row) for row in self._cursor.fetchall()]
        except Exception as e:
            raise QueryException(str(e)) from e
        finally:
            if self.get_transaction_level() <= 0:
                with contextlib.suppress(OSError, RuntimeError, AttributeError):
                    self._connection.close()
                self.open = 0

    def format_cursor_results(self, cursor_result):
        return [dict(row) for row in cursor_result]

    def select_many(self, query, bindings, amount):
        if not self.open:
            self.make_connection()
        self._cursor = self._connection.cursor()
        self.statement(query, bindings)

        try:
            result = self.format_cursor_results(self._cursor.fetchmany(amount))
            while result:
                yield result

                result = self.format_cursor_results(self._cursor.fetchmany(amount))
        finally:
            # Caller may abandon the generator (break, return, raise) before
            # the loop drains. Without this finally the SQLite connection
            # would stay open until GC, leaking handles in every paginated
            # iteration path.
            if self.get_transaction_level() <= 0:
                with contextlib.suppress(OSError, RuntimeError, AttributeError):
                    self._connection.close()
                self.open = 0
