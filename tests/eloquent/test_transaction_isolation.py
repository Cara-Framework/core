"""A transaction opened at an isolation level (``DB.transaction(isolation=...)``).

The level is a property of OPENING the transaction: the resolver hands it
to the outermost ``begin`` only, which sets it before the transaction's
first statement. Without it, the plain BEGIN as ever (READ COMMITTED on
PostgreSQL). Nested, the block is a savepoint and reads as its transaction
reads. A write that loses to a concurrent one fails the transaction
(SQLSTATE 40001). The level never stays on a pooled session. On SQLite
every transaction is serializable: the level changes no statement.

Runs on SQLite always, and on PostgreSQL in a scratch database as its owner
(it creates its table), from ``commons/cara``::

    ../../api/scripts/test-env.sh --db <label> --role owner -- \
        env PYTHONPATH=. ../../api/venv/bin/python -m pytest -q <this file>
"""

from __future__ import annotations

import importlib
import os
import sqlite3

import pytest

from cara.eloquent import (
    DatabaseManager,
    Isolation,
    read_scope,
    read_snapshot,
    sqlstate_of,
)
from cara.eloquent.connections.ConnectionResolver import _get_registry
from cara.eloquent.connections.PostgresConnection import PostgresConnection
from cara.exceptions import InvalidArgumentException

TABLE = "cara_isolation_probe"
READ = f"SELECT value FROM {TABLE} WHERE id = 1"
WRITE = f"UPDATE {TABLE} SET value = value + 1 WHERE id = 1"

# The table is created here, so the run connects as a role that may create
# one: the owner (``--role owner``) or the superuser (``--role superuser``).
_CREATES_TABLES = os.getenv("DB_ROLE") == "owner" or not os.getenv("DB_USERNAME")
_POSTGRES_READY = (
    os.getenv("CARA_RUN_INTEGRATION") == "1"
    and os.getenv("DB_DATABASE", "").startswith("synk_scratch_")
    and _CREATES_TABLES
)
postgres_only = pytest.mark.skipif(
    not _POSTGRES_READY,
    reason=(
        "set CARA_RUN_INTEGRATION=1, DB_DATABASE named synk_scratch_* "
        "and a role that may create a table (--role owner)"
    ),
)


def _postgres_details(**extra) -> dict:
    owner = os.getenv("DB_ROLE") == "owner"
    user = os.getenv("DB_MIGRATION_USERNAME" if owner else "DB_USERNAME")
    password = os.getenv("DB_MIGRATION_PASSWORD" if owner else "DB_PASSWORD", "")
    return {
        "driver": "postgres",
        "host": os.getenv("DB_HOST", "localhost"),
        "database": os.environ["DB_DATABASE"],
        "user": user or os.getenv("USER"),
        "password": password,
        "port": int(os.getenv("DB_PORT", "5432")),
        "prefix": "",
        **extra,
    }


def _value(manager: DatabaseManager, connection: str = "app") -> int:
    return int(manager.select_one(READ, connection=connection)["value"])


def _level_read(manager: DatabaseManager) -> str:
    return manager.select_one("SHOW transaction_isolation")["transaction_isolation"]


@pytest.fixture
def pg():
    """``app`` (the block's connection) and ``writer`` (autocommits) on one
    scratch database, the probe row (1, 0) committed."""
    manager = DatabaseManager(
        "app", {"app": _postgres_details(), "writer": _postgres_details()}
    )
    manager.statement(f"DROP TABLE IF EXISTS {TABLE}", connection="writer")
    manager.statement(
        f"CREATE TABLE {TABLE} (id int PRIMARY KEY, value int NOT NULL)",
        connection="writer",
    )
    manager.statement(f"INSERT INTO {TABLE} VALUES (1, 0)", connection="writer")
    try:
        yield manager
    finally:
        manager.statement(f"DROP TABLE IF EXISTS {TABLE}", connection="writer")


@postgres_only
def test_repeatable_read_does_not_see_a_change_committed_between_two_reads(pg):
    with pg.transaction("app", isolation=Isolation.REPEATABLE_READ):
        before = _value(pg)
        pg.statement(WRITE, connection="writer")
        after = _value(pg)
    assert (before, after) == (0, 0)
    assert _value(pg) == 1


@postgres_only
def test_without_a_level_the_block_sees_a_change_committed_between_two_reads(pg):
    with pg.transaction("app"):
        before = _value(pg)
        assert _level_read(pg) == "read committed"
        pg.statement(WRITE, connection="writer")
        after = _value(pg)
    assert (before, after) == (0, 1)


@postgres_only
def test_inside_a_callers_transaction_the_block_reads_as_that_transaction(pg):
    with (
        pg.transaction("app"),
        pg.transaction("app", isolation=Isolation.REPEATABLE_READ),
    ):
        assert pg.transaction_level("app") == 2
        assert _level_read(pg) == "read committed"
        before = _value(pg)
        pg.statement(WRITE, connection="writer")
        after = _value(pg)
    assert (before, after) == (0, 1)


@postgres_only
def test_a_write_that_loses_to_a_concurrent_one_fails_the_transaction(pg):
    with (
        pytest.raises(Exception) as raised,  # noqa: PT011 — the SQLSTATE is the claim
        pg.transaction("app", isolation=Isolation.REPEATABLE_READ),
    ):
        _value(pg)
        pg.statement(WRITE, connection="writer")
        pg.statement(WRITE)
    assert sqlstate_of(raised.value) == "40001"
    assert pg.transaction_level("app") == 0
    assert _get_registry().get("app") is None
    assert _value(pg) == 1  # the writer's change only


@postgres_only
def test_the_level_does_not_stay_on_the_pooled_session(pg):
    # A name of its own: a pool of ONE session, so every block below runs
    # on the same server session (its backend pid says so).
    name = "cara_isolation_pool"
    pooled = DatabaseManager(
        name,
        {
            name: _postgres_details(
                connection_pooling_enabled=True, connection_pooling_max_size=1
            )
        },
    )

    def pid() -> int:
        return int(pooled.select_one("SELECT pg_backend_pid() AS pid")["pid"])

    sessions = set()
    with pooled.transaction(name, isolation=Isolation.SERIALIZABLE):
        assert _level_read(pooled) == "serializable"
        sessions.add(pid())
    with pooled.transaction(name):
        assert _level_read(pooled) == "read committed"
        sessions.add(pid())
    with (
        pytest.raises(RuntimeError, match="stop"),
        pooled.transaction(name, isolation=Isolation.REPEATABLE_READ),
    ):
        sessions.add(pid())
        raise RuntimeError("stop")
    with pooled.transaction(name):
        assert _level_read(pooled) == "read committed"
        sessions.add(pid())
    assert _level_read(pooled) == "read committed"
    assert len(sessions) == 1


@postgres_only
@pytest.mark.parametrize("isolation", list(Isolation))
def test_every_level_is_the_transactions_own(pg, isolation):
    with pg.transaction("app", isolation=isolation):
        assert _level_read(pg) == isolation.value
    assert _level_read(pg) == "read committed"


def _sqlite(tmp_path) -> DatabaseManager:
    path = tmp_path / "isolation.sqlite"
    raw = sqlite3.connect(path)
    raw.executescript(
        "PRAGMA journal_mode=WAL;"
        f"CREATE TABLE {TABLE} (id INTEGER PRIMARY KEY, value INTEGER NOT NULL);"
        f"INSERT INTO {TABLE} VALUES (1, 0);"
    )
    raw.commit()
    raw.close()
    details = {"driver": "sqlite", "database": str(path)}
    return DatabaseManager("app", {"app": details, "writer": dict(details)})


def test_a_level_that_is_not_an_isolation_is_refused_before_anything_opens(tmp_path):
    manager = _sqlite(tmp_path)
    with (
        pytest.raises(InvalidArgumentException, match="Not a transaction isolation"),
        manager.transaction("app", isolation="repeatable read; select 1"),
    ):
        pass
    assert manager.transaction_level("app") == 0
    assert _get_registry().get("app") is None


def test_inside_read_snapshot_another_level_is_refused_before_any_session(monkeypatch):
    scoped = importlib.import_module("cara.eloquent.connections.PostgresScopedReads")
    opened: list = []
    monkeypatch.setattr(scoped, "open_session", lambda *args: opened.append(args))
    wrapper = PostgresConnection(host="h", database="d", user="u", full_details={})
    with (
        read_snapshot(),
        read_scope(),
        pytest.raises(InvalidArgumentException, match="repeatable read"),
    ):
        wrapper.begin(isolation=Isolation.SERIALIZABLE)
    assert opened == []
    assert wrapper.transaction_level == 0


@pytest.mark.parametrize("isolation", [None, Isolation.REPEATABLE_READ])
def test_on_sqlite_every_transaction_is_serializable(tmp_path, monkeypatch, isolation):
    manager = _sqlite(tmp_path)
    sent: list[str] = []
    module = importlib.import_module("cara.eloquent.connections.SQLiteConnection")
    real_connect = module.sqlite3.connect

    def traced(*args, **kwargs):
        handle = real_connect(*args, **kwargs)
        handle.set_trace_callback(sent.append)
        return handle

    monkeypatch.setattr(module.sqlite3, "connect", traced)
    with manager.transaction("app", isolation=isolation):
        before = _value(manager)
        manager.statement(WRITE, connection="writer")
        after = _value(manager)
    assert (before, after) == (0, 0)
    assert _value(manager) == 1
    assert sent.count("BEGIN DEFERRED") == 1
