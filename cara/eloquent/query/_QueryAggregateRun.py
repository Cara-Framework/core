"""Scalar aggregates of ``QueryBuilder``: ``sum`` / ``count`` / ``max``.

Each runs one statement and answers one value. A query whose rows are a
window, a union, a DISTINCT selection or a grouping is aggregated over those
rows (``SELECT <agg> FROM (<query>)``); an aggregate no single value answers
is refused before anything runs.
"""

from __future__ import annotations

import re

from cara.exceptions import QueryException


def _qb_sum(self, column, dry=False):
    """Get the sum of a column's values.

    Returns:
        The sum in the column's native type — a ``NUMERIC`` column
        sums to ``Decimal`` — or ``None`` when the filter matches
        zero rows (Postgres' ``SUM`` over an empty set returns
        ``NULL``, which psycopg surfaces as Python ``None``).
        Callers that want a numeric zero MUST coerce explicitly,
        and money coerces to ``Decimal``, never ``float``:
        ``qb.sum("amount") or Decimal("0")``.

    Pre-fix the docstring read "or 0 if no results" — incorrect,
    since every call site that didn't ``or 0`` would have hit a
    ``TypeError`` on the empty-table path (``None * 1`` raises).
    The aggregate ``COUNT`` does coerce to ``0`` on empty, but
    ``SUM`` / ``AVG`` / ``MIN`` / ``MAX`` all surface ``None``
    because the SQL semantics differ. The docstring then went on
    to advertise ``float(qb.sum("amount") or 0)`` as canonical,
    which is how the float hop in ``_run_aggregate`` survived
    review — a recommended pattern that loses precision on the
    very column type it was written for.
    """
    return self._run_aggregate("SUM", column, dry)


def _qb_count(self, column=None, dry=False):
    """Get the number of records matching the query.

    Args:
        column: Optional column to count (defaults to *).
        dry: If True, return the builder instead of executing.

    Returns:
        int -- The count of matching records.
    """
    col = column or "*"
    return self._run_aggregate("COUNT", col, dry)


def _qb_max(self, column, dry=False):
    """Get the maximum value of a column.

    Returns:
        The max value, or None if no results.
    """
    return self._run_aggregate("MAX", column, dry)


def _aggregate_over(grammar, function, column, alias, inner_sql) -> str:
    """``SELECT <function>(<column>) AS <alias> FROM (<inner_sql>)``.

    The derived table exposes each column by its unqualified name.
    """

    def quoted(name):
        return grammar.column_string().format(
            column=grammar.escape_identifier(name), separator=""
        )

    target = "*" if column == "*" else quoted(column.rsplit(".", 1)[-1])
    return (
        f"SELECT {function}({target}) AS {quoted(alias)} "
        f"FROM ({inner_sql}) AS cara_aggregate"
    )


_RAW_SELECT_ALIAS_RE = re.compile(r"\s+AS\s+[\"`]?(\w+)[\"`]?\s*$", re.IGNORECASE)


def _selected_names(columns) -> set[str]:
    """The names a selection exposes to a derived table around it.

    A plain column exposes its alias or its last segment; a raw expression
    or a sub-select only the alias it names. ``*`` exposes nothing by name.
    """
    names: set[str] = set()
    for expression in columns:
        alias = getattr(expression, "alias", None)
        if alias:
            names.add(str(alias))
            continue
        text = str(getattr(expression, "column", "") or "").strip()
        if getattr(expression, "raw", False):
            named = _RAW_SELECT_ALIAS_RE.search(text)
            if named:
                names.add(named.group(1))
            continue
        name = text.rsplit(".", 1)[-1].strip('"`')
        if name and name != "*":
            names.add(name)
    return names


def _refuse_an_aggregate_without_one_answer(builder, function, column) -> None:
    """Refuse a scalar aggregate that no single value answers.

    A grouped query returns one row per group, so the only scalar that
    speaks for all of it is how many rows it returns (``count()``); a SUM
    or MAX of "the grouped query" is one value per group, and reading one
    row of it answered the first group's value. A DISTINCT query returns
    its distinct selected rows: an aggregate of a column it selects has
    the plain meaning (``select("sku").distinct().count("sku")`` = how many
    distinct SKUs); of a column it does not select, or over a bare
    ``SELECT DISTINCT *``, it has none.
    """
    if column == "*":
        return
    if builder._group_by:
        raise QueryException(
            f"{function}({column}) over a grouped query has one answer per group; "
            "count() counts the groups, get() reads each group's value."
        )
    if column.rsplit(".", 1)[-1] not in _selected_names(builder._columns):
        raise QueryException(
            f"{function}({column}) over a DISTINCT query must aggregate a column "
            "the query selects; select it, or aggregate without distinct()."
        )


def _qb_run_aggregate(self, function, column, dry=False):
    """Execute an aggregate function and return the scalar result.

    Handles stripping ORDER BY (invalid in aggregate-only queries)
    and cleaning up builder state afterward.

    Returns:
        The aggregate result in the driver's NATIVE type — a
        Postgres ``NUMERIC`` column arrives as ``Decimal`` and
        leaves as ``Decimal``. ``None`` when the filter matched
        zero rows, except ``COUNT``, which is ``0`` on empty
        because the SQL semantics differ.

    Pre-fix this branch ran ``float(val)`` for ``AVG`` / ``SUM``
    while ``MIN`` / ``MAX`` / ``COUNT`` on the very same line
    returned the native value — so the same column answered in
    two different types depending on which aggregate you asked
    for. Worse, the float hop destroys money: at cara's own
    ``NUMERIC(17,6)`` ceiling,
    ``float(Decimal('99999999999.999999'))`` is
    ``100000000000.0`` — a penny short of a hundred billion
    rounded up to exactly a hundred billion, silently. Money is
    ``Decimal`` end-to-end; the aggregate does not get to
    downgrade it.
    """
    alias = f"m_{function.lower()}_result"

    if dry or self.dry:
        self.aggregate(function, f"{column} as {alias}")
        return self

    # A query whose rows are a window (LIMIT / OFFSET), a union, a DISTINCT
    # selection or a grouping is aggregated over those rows: ``SELECT agg
    # FROM (<query>)``. Compiled flat, ``offset(20).limit(10).count()`` was
    # ``SELECT COUNT(*) ... LIMIT 10 OFFSET 20`` — one aggregate row,
    # skipped, so the count answered 0 — a union aggregated its first arm
    # only, ``select("sku").distinct().count()`` compiled ``SELECT DISTINCT
    # sku, COUNT(*)`` (PostgreSQL refuses it, SQLite counted every row) and
    # a grouped ``count()`` / ``sum()`` read one row: the first group's
    # value. An aggregate no single value answers is refused first, with
    # the builder untouched. The row lock is never part of an aggregate
    # statement (PostgreSQL refuses FOR UPDATE with an aggregate).
    over_selection = bool(self._group_by) or bool(self._distinct)
    if over_selection:
        _refuse_an_aggregate_without_one_answer(self, function, column)
    saved = {
        "_order_by": self._order_by,
        "_columns": self._columns,
        "_aggregates": self._aggregates,
        "lock": self.lock,
        "_lock_modifier": self._lock_modifier,
    }
    self.lock = False
    self._lock_modifier = {"skip_locked": False, "nowait": False, "of": []}
    windowed = (
        self._limit is not False
        and self._limit is not None
        or self._offset not in (False, None, 0)
        or bool(self._unions)
    )
    over_rows = windowed or over_selection
    if not windowed:
        # Without a window the order of the rows changes no aggregate.
        self._order_by = ()
    if not over_rows:
        self.aggregate(function, f"{column} as {alias}")
        # ROOT CAUSE (two defects in the old save/restore):
        # * Explicit select columns stayed beside the aggregate, so
        #   ``select("id", "name").count()`` compiled ``SELECT id, name,
        #   COUNT(*)``. SQLite answers it; PostgreSQL refuses it ("must
        #   appear in the GROUP BY clause"). An ungrouped, non-DISTINCT
        #   aggregate selects the aggregate alone, like Laravel.
        # * ``_order_by`` was put back in a ``finally`` — AFTER
        #   ``to_qmark()`` had reset the builder — so the caller's ORDER BY
        #   leaked into the next query built on a reused builder, alone,
        #   without its wheres. The state is restored only when compiling
        #   failed, i.e. when the builder was never reset and still holds
        #   the rest of the query.
        self._columns = ()
    try:
        sql = self.to_qmark()
    except BaseException:
        for name, value in saved.items():
            setattr(self, name, value)
        raise
    if over_rows:
        sql = _aggregate_over(self.grammar(), function, column, alias, sql)
    result = self.new_connection().query(sql, self._bindings, results=1)

    if result is None:
        return 0 if function == "COUNT" else None

    if isinstance(result, dict):
        val = result.get(alias)
        if val is not None:
            return val
        return 0 if function == "COUNT" else None

    prepared = list(result.values())
    if not prepared:
        return 0 if function == "COUNT" else None
    return prepared[0]
