"""A statement that costs more to plan than to run is kept prepared.

psycopg2 sends text, so PostgreSQL plans every run of a statement anew. A
statement of 130 KB took 29 ms to plan and two to run, for every sale.
``DB.select_prepared`` keeps the second run's plan in the session: plain
bindings are part of the text (another workspace is another statement), a
``Parameter`` is what changes from run to run.

Driven through a fake session that records what it is sent.
"""

from __future__ import annotations

from psycopg2.extensions import adapt

from cara.eloquent import Parameter, PreparedStatements, split_parameters
from cara.eloquent.connections.PreparedStatements import PREPARED_KEPT


class _Session:
    """One driver connection."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, list]] = []

    def cursor(self):
        return _Cursor(self)


class _Cursor:
    def __init__(self, session: _Session) -> None:
        self.session = session

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False

    def mogrify(self, sql, bindings):
        return (
            sql % tuple(adapt(each).getquoted().decode() for each in bindings)
        ).encode()

    def execute(self, sql, bindings=None):
        self.session.sent.append((sql, list(bindings or [])))


class _Connection:
    def __init__(self, session: _Session, level: int = 1) -> None:
        self._connection = session
        self._cursor = session.cursor()
        self._level = level

    def get_transaction_level(self) -> int:
        return self._level

    def statement(self, sql, bindings=()):
        self._cursor.execute(sql, bindings)


_SQL = "SELECT * FROM t WHERE tenant_id = %s AND id = ANY(%s::bigint[]) AND n LIKE 'a%%'"


def _run(session: _Session, tenant: int, ids: list[int], *, level: int = 1) -> list[str]:
    before = len(session.sent)
    PreparedStatements.of(session).run(
        _Connection(session, level), _SQL, [tenant, Parameter(ids, "bigint[]")]
    )
    return [sql for sql, _bindings in session.sent[before:]]


def test_a_parameter_stays_one_and_a_plain_binding_is_text():
    ids = Parameter([1, 2], "bigint[]")

    text, plain, parameters = split_parameters(
        "a = %s AND b = ANY(%s) AND c = ANY(%s) AND d LIKE 'x%%'", [7, ids, ids]
    )

    assert text == "a = %s AND b = ANY($1) AND c = ANY($1) AND d LIKE 'x%%'"
    assert plain == [7]
    assert parameters == [ids]


def test_a_parameter_in_an_ordinary_statement_is_its_value():
    assert adapt(Parameter([1, 2], "bigint[]")).getquoted() == b"ARRAY[1,2]"
    assert adapt(Parameter([], "bigint[]")).getquoted() == b"'{}'"


def test_the_second_run_prepares_and_the_third_only_executes():
    session = _Session()

    assert _run(session, 7, [1]) == [_SQL]
    prepare, execute, back = _run(session, 7, [2])
    assert prepare.startswith("PREPARE cara_") and "(bigint[]) AS " in prepare
    assert "tenant_id = 7 AND id = ANY($1::bigint[]) AND n LIKE 'a%'" in prepare
    assert execute.startswith("SET LOCAL plan_cache_mode = force_generic_plan; EXECUTE")
    # Handed back before anything else of the transaction plans under it.
    assert back == "SET LOCAL plan_cache_mode TO DEFAULT"
    assert _run(session, 7, [3, 4]) == [execute, back]
    assert session.sent[-2][1] == [[3, 4]]


def test_a_session_keeps_the_last_ones_and_another_session_its_own():
    session = _Session()
    for tenant in range(PREPARED_KEPT + 1):
        _run(session, tenant, [1])
        last = _run(session, tenant, [1])
    gone = [sql for sql in last if sql.startswith("DEALLOCATE")]
    assert len(gone) == 1
    # The one let go is met again like any other: once plain, then prepared.
    assert _run(session, 0, [1]) == [_SQL]
    assert _run(session, 0, [1])[0].startswith("PREPARE")

    assert _run(_Session(), 1, [1]) == [_SQL]


def test_outside_a_transaction_there_is_no_setting_to_hand_back():
    session = _Session()
    _run(session, 7, [1], level=0)
    sent = _run(session, 7, [1], level=0)
    assert [sql.split()[0] for sql in sent] == ["PREPARE", "SET"]
