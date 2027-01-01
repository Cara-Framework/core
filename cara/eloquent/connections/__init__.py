"""Eloquent — layer barrel (generated, DOCTRINE §5.1). — connections subpackage."""

from cara._LazyExports import _install_lazy_exports

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "BaseConnection": (".BaseConnection", "BaseConnection"),
    "ConnectionFactory": (".ConnectionFactory", "ConnectionFactory"),
    "ConnectionResolver": (".ConnectionResolver", "ConnectionResolver"),
    "PREPARED_KEPT": (".PreparedStatements", "PREPARED_KEPT"),
    "PostgresConnection": (".PostgresConnection", "PostgresConnection"),
    "PostgresNotificationListener": (
        ".PostgresNotificationListener",
        "PostgresNotificationListener",
    ),
    "PostgresPool": (".PostgresPool", "PostgresPool"),
    "PostgresRowCursor": (".PostgresRowCursor", "PostgresRowCursor"),
    "PostgresScopedReads": (".PostgresScopedReads", "PostgresScopedReads"),
    "PreparedStatements": (".PreparedStatements", "PreparedStatements"),
    "SQLiteConnection": (".SQLiteConnection", "SQLiteConnection"),
    "TransactionMark": (".TransactionMark", "TransactionMark"),
    "begin_at": (".PostgresReadSnapshot", "begin_at"),
    "begin_in_snapshot": (".PostgresReadSnapshot", "begin_in_snapshot"),
    "build_relations": (".PostgresReadSnapshot", "build_relations"),
    "database_pool_stats": (".PostgresPool", "database_pool_stats"),
    "lookup_keys": (".PostgresReadSnapshot", "lookup_keys"),
    "open_session": (".PostgresReadSnapshot", "open_session"),
    "regexp": (".SQLiteConnection", "regexp"),
    "reset_registry": (".ConnectionResolver", "reset_registry"),
    "scope_snapshot": (".PostgresScopedReads", "scope_snapshot"),
    "split_parameters": (".PreparedStatements", "split_parameters"),
}

__all__ = [
    "BaseConnection",
    "ConnectionFactory",
    "ConnectionResolver",
    "PREPARED_KEPT",
    "PostgresConnection",
    "PostgresNotificationListener",
    "PostgresPool",
    "PostgresRowCursor",
    "PostgresScopedReads",
    "PreparedStatements",
    "SQLiteConnection",
    "TransactionMark",
    "begin_at",
    "begin_in_snapshot",
    "build_relations",
    "database_pool_stats",
    "lookup_keys",
    "open_session",
    "regexp",
    "reset_registry",
    "scope_snapshot",
    "split_parameters",
]

_install_lazy_exports(__name__, _LAZY_EXPORTS)
