"""Statistics on an expression are a declared schema object like any other.

An index on an expression gives the planner no estimate when the index is
partial, so a model declares ``CREATE STATISTICS name ON (expression) FROM
table``. The planner of schema changes could not tell whether a database
already had such an object and refused the whole plan; it now reads as
``statistics_object:<name>``.
"""

from __future__ import annotations

from cara.schema import LiveSchema, plan
from cara.schema.EntryStatements import creations, locks_table, undo_missing
from cara.schema.Objects import created_objects

_UP = (
    "CREATE STATISTICS IF NOT EXISTS ledger_buyer_stats "
    "ON (LOWER(data ->> 'buyer')) FROM ledger"
)
_DOWN = "DROP STATISTICS IF EXISTS ledger_buyer_stats"


def _live(names: set[str]) -> LiveSchema:
    return LiveSchema(
        tables={
            "ledger": {
                "id": {"data_type": "bigint", "is_nullable": False, "max_length": None}
            }
        },
        checks={},
        indexes={},
        constraint_indexes={},
        relation_kinds={"ledger": "BASE TABLE"},
        extended_statistics={"ledger": names},
    )


def _model() -> dict:
    return {
        "table": "ledger",
        "has_fields_method": True,
        "fields": {"id": {"type": "big_increments", "params": {}}},
        "indexes": [{"name": "ledger_buyer_stats", "up": _UP, "down": _DOWN}],
    }


def test_it_reads_as_one_kind_qualified_object():
    assert created_objects(_UP) == {"statistics_object:ledger_buyer_stats"}
    # Writers go on: it takes no lock a write waits for.
    assert locks_table(_UP) is False


def test_a_database_that_has_it_plans_nothing_and_one_without_creates_it():
    assert plan([_model()], _live({"ledger_buyer_stats"}))[0] == []

    (operation,) = plan([_model()], _live(set()))[0]
    assert (operation.forward_sql, operation.reverse_sql) == (_UP, _DOWN)


def test_a_half_present_entry_drops_only_what_it_made():
    (creation,) = creations(_UP)
    reverse = undo_missing(_UP, "ledger", _live(set()), {creation.object_name})
    assert reverse == "DROP STATISTICS IF EXISTS ledger_buyer_stats"
