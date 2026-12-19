"""Mutation, compilation and aggregate operations for ``QueryBuilder``."""

from __future__ import annotations

import inspect
import logging
from copy import deepcopy
from typing import Self

from cara.eloquent.expressions import (
    QueryExpression,
    SelectExpression,
    SubGroupExpression,
)
from cara.exceptions import (
    InvalidArgumentException,
)
from cara.facades import Log
from cara.support import Collection

from ..schema import Schema
from ._QuerySafety import _record_key
from ._QuerySelection import _empty_query_state
from .grammars.BaseGrammar import _clean_statement

_logger = logging.getLogger("cara.eloquent.query")
QueryBuilder: type


def _bind_query_builder(builder_type: type) -> None:
    global QueryBuilder
    QueryBuilder = builder_type


def _qb_set_action(self, action) -> Self:
    """
    Sets the action that the query builder should take when the query is built.

    Arguments:
        action {string} -- The action that the query builder should take.

    Returns:
        self
    """
    self._action = action
    return self


def _qb_get_grammar(self):
    """
    Initializes and returns the grammar class.

    Returns:
        cara.eloquent.grammar.Grammar -- An ORM grammar class.
    """

    # Either _creates when creating, otherwise use columns
    columns = self._creates or self._columns
    if not columns and not self._aggregates and self._model:
        self.select(*self._model.get_selects())
        columns = self._columns

    grammar_instance = self.grammar(
        columns=columns,
        table=self._table,
        wheres=self._wheres,
        limit=self._limit,
        offset=self._offset,
        updates=self._updates,
        aggregates=self._aggregates,
        order_by=self._order_by,
        group_by=self._group_by,
        distinct=self._distinct,
        lock=self.lock,
        joins=self._joins,
        having=self._having,
    )

    # Carry row-lock modifiers (SKIP LOCKED / NOWAIT / OF) separately so
    # the base share/update lock map stays untouched; process_locks reads
    # them off the instance.
    grammar_instance._lock_modifier = getattr(
        self, "_lock_modifier", {"skip_locked": False, "nowait": False, "of": []}
    )
    grammar_instance._returning = getattr(self, "_returning", ())

    # Pass upsert data to grammar if it's an upsert action
    if hasattr(self, "_upsert_values"):
        grammar_instance._upsert_values = getattr(self, "_upsert_values", [])
        grammar_instance._upsert_unique_by = getattr(self, "_upsert_unique_by", [])
        grammar_instance._upsert_update = getattr(self, "_upsert_update", [])
        grammar_instance._upsert_conflict_guard = getattr(
            self, "_upsert_conflict_guard", None
        )

    return grammar_instance


def _qb_to_sql(self):
    """
    Compiles the QueryBuilder class into a SQL statement.

    Returns:
        self
    """

    sql, _bindings = self._compile_statement(qmark=False)
    return sql


def _qb_explain(self):
    """
    Explains the Query execution plan.

    Returns:
        Collection
    """
    sql = self.to_sql()
    explanation = self.statement(f"EXPLAIN {sql}")
    return explanation


def _qb_dump_sql(self, pretty: bool = True):
    """Compile the query without executing and return (sql, bindings).

    Equivalent to Laravel's ``$query->toSql() + $query->getBindings()`` in one
    call. Uses the qmark path so bindings are isolated from the SQL string.

    Example:
        sql, params = Model.active().where("id", 5).dump_sql()
    """
    # to_qmark() has a side effect of resetting the builder; take a copy first
    # so subsequent calls on the original builder still work. The dump IS the
    # executed statement (scopes, unions and raw fragments as they run): it
    # used to compile its own variant through the display cleanup, which
    # rewrote ``,)`` inside raw fragments and left the unions out, and callers
    # execute what it returns.
    cloned = deepcopy(self)
    sql = cloned.to_qmark()
    bindings = list(cloned._bindings)
    if pretty:
        # Swap '?' placeholders for %s for psycopg-style display
        sql = sql.replace("'?'", "%s")
    return sql, bindings


def _qb_debug_sql(self) -> Self:
    """Print compiled SQL + bindings to stderr (dev-aid). Returns self for chaining.

    Example:
        rows = Model.active().where("status", "active").debug_sql().get()
        # stderr: [SQL] SELECT ... FROM "model" WHERE "status" = %s
        # stderr: [BIND] ['active']
    """

    sql, bindings = self.dump_sql()
    Log.debug("[SQL] %s", sql, category="db.debug")
    Log.debug("[BIND] %s", bindings, category="db.debug")
    return self


def _qb_run_scopes(self) -> Self:
    # ROOT CAUSE (2026-04-23): ``_global_scopes`` is a class-level
    # dict shared across every QueryBuilder instance. Under the
    # threaded queue worker (and ``--concurrency=8`` sync runs) two
    # threads can race here — thread A is iterating while thread B
    # calls ``with_global_scope()`` on the same model class, which
    # mutates the same dict. Python raises ``RuntimeError:
    # dictionary changed size during iteration`` and the query
    # aborts. Snapshot to a list before iterating so the iterator
    # is frozen for the duration of ``scope(self)`` calls. Any
    # scopes registered mid-iteration will apply on the next query,
    # which matches Laravel's semantics.
    scopes = list(self._global_scopes.get(self._action, {}).items())
    if scopes and any(_joins_with_or(where) for where in self._wheres[1:]):
        # A scope ANDs its predicate onto the caller's wheres, and AND binds
        # tighter than OR: ``a OR b AND tenant_id = ?`` reads as
        # ``a OR (b AND tenant_id = ?)`` — every row matching ``a``, in every
        # tenant and trashed or not, for reads, updates and deletes alike.
        # Group the caller's wheres first (Laravel's
        # ``addNewWheresWithinGroup``) so every scope constrains all of them.
        group = self.new()
        group._wheres = self._wheres
        self._wheres = (QueryExpression(None, "=", SubGroupExpression(group)),)
    for _name, scope in scopes:
        scope(self)

    return self


def _joins_with_or(where) -> bool:
    """Whether the grammar joins ``where`` to the one before it with OR."""
    keyword = getattr(where, "keyword", None)
    return isinstance(keyword, str) and keyword.lower() == "or"


def _qb_to_qmark(self):
    """
    Compiles the QueryBuilder class into a Qmark SQL statement.

    Returns:
        self
    """

    sql, self._bindings = self._compile_statement(qmark=True)

    self.reset()

    return sql


def _render(compiled, qmark: bool) -> str:
    # ``to_qmark()`` for the executed form: it keeps the caller's quoted text
    # byte for byte, where the display form (``to_sql()``) drops ``,)``.
    return compiled.to_qmark() if qmark else compiled.to_sql()


def _has_window(builder) -> bool:
    """Whether ``builder`` carries ORDER BY, LIMIT or OFFSET of its own."""
    return bool(builder._order_by) or any(
        value is not False and value is not None
        for value in (builder._limit, builder._offset)
    )


def _qb_compile_statement(self, qmark: bool = False):
    """Compile the statement: ``(sql, bindings)``. Scopes run first.

    A union compiles as ``<arm> UNION <arm> ... ORDER BY .. LIMIT .. OFFSET
    .. <lock>``: the builder's own order, window and lock apply to the whole
    union, after the last arm. Appending ``UNION (...)`` to the fully
    compiled base statement put them between the arms, which no database
    accepts (``first()`` / ``exists()`` on a union failed). An arm with its
    own order, window or unions is read through a derived table, the one
    form every dialect takes.
    """
    self.run_scopes()
    if not self._unions:
        grammar = self.get_grammar()
        return _render(grammar.compile(self._action, qmark=qmark), qmark), (
            grammar._bindings
        )

    tail_state = {
        "_order_by": (),
        "_limit": False,
        "_offset": False,
        "lock": False,
    }
    saved = {name: getattr(self, name) for name in tail_state}
    for name, value in tail_state.items():
        setattr(self, name, value)
    try:
        arm_grammar = self.get_grammar()
        parts = [_render(arm_grammar.compile(self._action, qmark=qmark), qmark)]
    finally:
        for name, value in saved.items():
            setattr(self, name, value)
    bindings = list(arm_grammar._bindings)

    for index, (child, all_flag) in enumerate(self._unions, start=1):
        child = deepcopy(child)
        derived = _has_window(child) or bool(child._unions)
        child_sql, child_bindings = child._compile_statement(qmark=qmark)
        if derived:
            child_sql = f"SELECT * FROM ({child_sql}) AS cara_union_{index}"
        parts.append(f"{'UNION ALL' if all_flag else 'UNION'} {child_sql}")
        bindings.extend(child_bindings)

    tail_grammar = self.get_grammar()
    tail = " ".join(
        (
            tail_grammar.process_order_by(),
            tail_grammar.process_limit(),
            tail_grammar.process_offset(),
            tail_grammar.process_locks(),
        )
    )
    parts.append(_clean_statement(tail, display=not qmark))
    bindings.extend(tail_grammar._bindings)
    return " ".join(part for part in parts if part), tuple(bindings)


def _qb_new(self):
    """
    Creates a new QueryBuilder class.

    Returns:
        QueryBuilder -- The ORM QueryBuilder class.
    """
    builder = QueryBuilder(
        grammar=self.grammar,
        connection_class=self.connection_class,
        connection=self.connection,
        connection_driver=self._connection_driver,
        model=self._model,
        # The model's local scopes: a group callback
        # (``where(lambda q: q.latest_first())``) reached for them on a
        # builder that had none and raised AttributeError.
        scopes=self._scopes,
        database_manager=self._db_manager,
    )

    if self._table:
        builder.table(self._table.name)

    return builder


def _qb_avg(self, column, dry=False):
    """Get the average value of a column.

    Returns:
        The average value, or None if no results.
    """
    return self._run_aggregate("AVG", column, dry)


def _qb_min(self, column, dry=False):
    """Get the minimum value of a column.

    Returns:
        The min value, or None if no results.
    """
    return self._run_aggregate("MIN", column, dry)


def _qb_extract_operator_value(self, *args):
    operators = [
        "=",
        ">",
        ">=",
        "<",
        "<=",
        "!=",
        "<>",
        "like",
        "not like",
        # PostgreSQL case-insensitive LIKE — passes through to the
        # grammar verbatim, same as "like".
        "ilike",
        "not ilike",
        "regexp",
        "not regexp",
    ]

    operator = operators[0]

    value = None

    if (len(args)) >= 2:
        operator = args[0]
        value = args[1]
    elif len(args) == 1:
        value = args[0]

    if operator not in operators:
        raise InvalidArgumentException(
            "Invalid comparison operator. The operator can be {}".format(
                ", ".join(operators)
            )
        )

    return operator, value


def _qb_call(self):
    """
    Magic method to standardize what happens when the query builder object is called.

    Returns:
        self
    """
    return self


def _qb_macro(self, name, callable) -> Self:
    self._macros.update({name: callable})
    return self


def _qb_when(self, conditional, callback, otherwise=None) -> Self:
    """Apply the callback if the condition is truthy (Laravel-style).

    Supports two calling conventions::

        # Simple boolean — callback receives (builder,)
        query.when(filters.get("status"), lambda q: q.where("status", status))

        # Value forwarding — callback receives (builder, value)
        query.when(filters.get("status"), lambda q, v: q.where("status", v))

    The value-forwarding form avoids the need to close over variables
    or compute a flag + re-read the value separately.

    Args:
        conditional: The value to evaluate. If truthy, ``callback``
            is invoked. If ``conditional`` is callable, it is called
            first and the result is used.
        callback: ``(builder)`` or ``(builder, value)`` — called
            when ``conditional`` is truthy.
        otherwise: ``(builder)`` or ``(builder, value)`` — called
            when ``conditional`` is falsy.

    Returns:
        self
    """

    value = conditional() if callable(conditional) else conditional
    chosen = callback if value else otherwise
    _apply_branch(self, chosen, value)
    return self


def _apply_branch(builder, chosen, value) -> None:
    """Call a ``when()`` / ``unless()`` branch, forwarding the value only
    when the callback has a REQUIRED second positional parameter.

    Counting every parameter overwrote a defaulted one:
    ``when(flag, lambda q, s=status: q.where("status", s))`` compiled
    ``status IS True`` instead of ``status = 'active'``.
    """
    if chosen is None:
        return
    positional = (
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    )
    required = [
        parameter
        for parameter in inspect.signature(chosen).parameters.values()
        if parameter.kind in positional and parameter.default is inspect.Parameter.empty
    ]
    if len(required) >= 2:
        chosen(builder, value)
    else:
        chosen(builder)


def _qb_unless(self, conditional, callback, otherwise=None) -> Self:
    """Apply the callback if the condition is falsy (opposite of when).

    Supports the same value-forwarding convention as :meth:`when`.

    Args:
        conditional: The value to evaluate.
        callback: Called with the builder when condition is falsy.
        otherwise: Called with the builder when condition is truthy.

    Returns:
        self
    """

    value = conditional() if callable(conditional) else conditional
    chosen = callback if not value else otherwise
    _apply_branch(self, chosen, value)
    return self


def _qb_truncate(self, foreign_keys=False, dry=False):
    # TRUNCATE takes no WHERE: on a tenant-scoped table it empties every
    # workspace, so it runs only inside an explicit ``Tenancy.central()``.
    if any(
        str(name).startswith("_tenant_")
        for scopes in self._global_scopes.values()
        for name in scopes
    ):
        from cara.context import Tenancy  # local: cycle with cara.context

        if not Tenancy.is_central():
            raise RuntimeError(
                "truncate() on a tenant-scoped table requires Tenancy.central()."
            )
    sql = self.get_grammar().truncate_table(self.get_table_name(), foreign_keys)

    if dry or self.dry:
        return sql

    return self.new_connection().query(sql, ())


def _qb_exists(self):
    """Determine if any rows exist for the current query.

    Uses SELECT 1 ... LIMIT 1 for efficiency instead of fetching a full row.

    Returns:
        bool
    """
    saved_columns = self._columns
    saved_limit = self._limit
    if not self._unions:
        # A union's arms must select alike: only the LIMIT is set there.
        self._columns = (SelectExpression("1", raw=True),)
    self._limit = 1
    try:
        sql = self.to_qmark()
    except BaseException:
        # Compiling failed before the builder was reset: hand it back as it
        # was. After a successful ``to_qmark()`` the builder IS reset, and
        # restoring the caller's columns and limit there (the old
        # ``finally``) leaked them into the next query of a reused builder.
        self._columns = saved_columns
        self._limit = saved_limit
        raise
    result = self.new_connection().query(sql, self._bindings, results=1)
    return result is not None and result != {}


def _qb_doesnt_exist(self):
    """Determine if no rows exist for the current query.

    Returns:
        bool
    """
    return not self.exists()


def _qb_in_random_order(self):
    """Puts Query results in random order."""
    return self.order_by_raw(self.grammar().compile_random())


def _qb_new_from_builder(self, from_builder=None):
    """Create a new QueryBuilder copying all state from an existing builder.

    Returns:
        QueryBuilder
    """
    if from_builder is None:
        from_builder = self

    builder = QueryBuilder(
        grammar=self.grammar,
        connection_class=self.connection_class,
        connection=self.connection,
        connection_driver=self._connection_driver,
        model=from_builder._model,
        scopes=from_builder._scopes,
        schema=from_builder._schema,
        dry=from_builder.dry,
        database_manager=self._db_manager,
    )

    if self._table:
        builder.table(self._table.name)

    # The whole query, from the one field list ``reset()`` clears: copied
    # field by field, the clone lost the row lock, its modifiers and the
    # unions, so ``lock_for_update().chunk_by_id(...)`` read every page
    # unlocked.
    for name in _empty_query_state():
        setattr(builder, name, deepcopy(getattr(from_builder, name)))
    builder._sql = ""
    builder._bindings = tuple(deepcopy(from_builder._bindings))
    builder._macros = deepcopy(from_builder._macros)
    builder._global_scopes = deepcopy(from_builder._global_scopes)
    builder._eager_relation = deepcopy(from_builder._eager_relation)

    return builder


def _qb_clone(self):
    """Create an independent copy of this builder (Laravel-style).

    Useful when you need to run both count() and get() from the same
    base query without one operation corrupting the other.

    Returns:
        QueryBuilder
    """
    return self.new_from_builder(self)


def _qb_get_table_columns(self):
    return self.get_schema().get_columns(self._table.name)


def _qb_get_schema(self):
    return Schema(connection=self.connection)


def _qb_latest(self, *fields):
    """
    Gets the latest record.

    Returns:
        querybuilder
    """

    if not fields:
        fields = ("created_at",)

    return self.order_by(column=",".join(fields), direction="DESC")


def _qb_oldest(self, *fields):
    """
    Gets the oldest record.

    Returns:
        querybuilder
    """

    if not fields:
        fields = ("created_at",)

    return self.order_by(column=",".join(fields), direction="ASC")


def _qb_value(self, column: str):
    """Get a single column's value from the first result.

    Returns:
        The column value, or None if no results.
    """
    result = self.select(column).first()
    if result is None:
        return None
    # A row exposes the unqualified name: ``value("product.id")`` read
    # ``product.id`` off the row and answered None.
    return _record_key(result, column)


def _qb_pluck(self, column: str, key_by: str | None = None):
    """Get a Collection containing the values of a given column.

    Like Laravel's pluck(), returns a flat list of column values,
    or a dict keyed by another column.

    Args:
        column: The column to pluck values from.
        key_by: Optional column to use as dictionary keys.

    Returns:
        Collection -- A collection of values (or keyed dict).

    Example:
        names = User.where('active', True).pluck('name')
        # Collection(['Alice', 'Bob', 'Charlie'])

        users = User.pluck('name', 'id')
        # Collection({1: 'Alice', 2: 'Bob'})
    """
    if key_by:
        results = self.select(column, key_by).get()
    else:
        results = self.select(column).get()

    if not results:
        return Collection()

    # Rows are read by the unqualified names (``pluck("product.id")``
    # answered None for every row, and keyed every row onto None).
    if key_by:
        return Collection(
            {_record_key(item, key_by): _record_key(item, column) for item in results}
        )

    return Collection([_record_key(item, column) for item in results])
