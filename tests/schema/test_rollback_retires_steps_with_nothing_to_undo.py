"""``schema:rollback`` must retire the steps that have nothing to undo.

Found 2026-12-19 (cold hunt, cara-schema-tooling-2-01). A plan whose only
step is a standalone VALIDATE (``ConstraintDrift.left_not_valid``: the ADD
landed NOT VALID under an earlier plan) "Reversed 0 operation(s)", exit 0,
and left the row ``applied`` — so it stayed the latest applied plan and every
later bare rollback stuck on it. A plan holding an in-place ``REINDEX`` of an
INVALID index (``IndexDrift._rebuild``, no reverse by design) was refused as
irreversible. And a REINDEX that resumed a reviewed CONCURRENTLY build was
recorded with the REINDEX's empty reverse instead of the build's DROP INDEX.
"""

from __future__ import annotations

import importlib
from contextlib import contextmanager

from cara.schema import ADDITIVE, Operation, has_nothing_to_undo

_ROLLBACK_MODULE = importlib.import_module("cara.commands.core.SchemaRollbackCommand")
_APPLY_MODULE = importlib.import_module("cara.commands.core.SchemaApplyCommand")


class _LedgerDB:
    """One plan's applied ledger rows; records every statement sent."""

    def __init__(self, rows):
        self.rows = rows
        self.statements: list[tuple[str, list]] = []

    @contextmanager
    def transaction(self, connection=None):
        yield self

    @contextmanager
    def advisory_session(self, key, connection=None):
        yield True

    def select(self, query, bindings=(), connection=None):
        if "pg_index" in query:
            return [{"valid": True}]
        return [dict(row) for row in self.rows]

    def statement(self, query, bindings=(), connection=None):
        self.statements.append((query, list(bindings or [])))
        return 1

    def marked(self) -> set[str]:
        return {
            bindings[1]
            for query, bindings in self.statements
            if query.startswith("UPDATE") and "reversed" in query
        }


def _rollback(monkeypatch, rows, **options):
    db = _LedgerDB(rows)
    monkeypatch.setattr(_ROLLBACK_MODULE, "DB", db)
    cls = _ROLLBACK_MODULE.SchemaRollbackCommand
    command = cls.__new__(cls)
    command.application = None
    values = {"plan": "p2", "force": False, "dry_run": False, **options}
    command.option = values.get
    said: list[str] = []
    for level in ("info", "warning", "error", "success"):
        setattr(command, level, said.append)
    return command._rollback(), db, said


def test_a_plan_holding_only_a_standalone_validate_is_retired(monkeypatch):
    rows = [
        {
            "operation_key": "listing:listing_price_check:validate",
            "kind": "validate_check",
            "reverse_sql": None,
            "restores_data": True,
        }
    ]

    code, db, said = _rollback(monkeypatch, rows)

    assert code == 0, said
    assert db.marked() == {"listing:listing_price_check:validate"}, (
        "the VALIDATE stayed applied, so its plan stays the latest applied one "
        f"and a bare rollback never reaches the plan before it: {said}"
    )


def test_a_plan_with_an_in_place_rebuild_rolls_back_and_retires_it(monkeypatch):
    rows = [  # newest first
        {
            "operation_key": "listing:listing_sku_idx:rebuild",
            "kind": "rebuild_index",
            "reverse_sql": None,
            "restores_data": True,
        },
        {
            "operation_key": "listing:listing_tenant_idx",
            "kind": "create_index",
            "reverse_sql": "DROP INDEX CONCURRENTLY IF EXISTS listing_tenant_idx",
            "restores_data": True,
        },
    ]

    code, db, said = _rollback(monkeypatch, rows)

    assert code == 0, f"a REINDEX with nothing to undo blocked the rollback: {said}"
    assert any("DROP INDEX" in query for query, _ in db.statements)
    assert db.marked() == {
        "listing:listing_sku_idx:rebuild",
        "listing:listing_tenant_idx",
    }


def test_a_failed_reverse_leaves_the_settled_steps_applied(monkeypatch):
    rows = [
        {
            "operation_key": "listing:listing_price_check:validate",
            "kind": "validate_check",
            "reverse_sql": None,
            "restores_data": True,
        },
        {
            "operation_key": "listing.note",
            "kind": "alter_column",
            "reverse_sql": 'ALTER TABLE "listing" ALTER COLUMN "note" TYPE TEXT',
            "restores_data": True,
        },
    ]
    db = _LedgerDB(rows)

    def refuse(query, bindings=(), connection=None):
        if query.startswith("ALTER TABLE"):
            raise RuntimeError("lock timeout")
        db.statements.append((query, list(bindings or [])))

    db.statement = refuse
    monkeypatch.setattr(_ROLLBACK_MODULE, "DB", db)
    cls = _ROLLBACK_MODULE.SchemaRollbackCommand
    command = cls.__new__(cls)
    command.application = None
    command.option = {"plan": "p2", "force": False, "dry_run": False}.get
    for level in ("info", "warning", "error", "success"):
        setattr(command, level, lambda *_: None)

    assert command._rollback() == 1
    assert db.marked() == set()


def test_only_a_suffixed_rebuild_has_nothing_to_undo():
    assert has_nothing_to_undo("rebuild_index", "t:t_idx:rebuild")
    assert has_nothing_to_undo("validate_foreign_key", "t:t_fk:validate")
    # A REINDEX recorded under a reviewed build's key IS that build.
    assert not has_nothing_to_undo("rebuild_index", "t:t_idx")
    assert not has_nothing_to_undo("create_index", "t:t_idx")


def test_a_resumed_build_keeps_the_reviewed_reverse():
    reviewed = Operation(
        kind="create_index",
        table="t",
        key="t:t_idx",
        forward_sql='CREATE INDEX CONCURRENTLY IF NOT EXISTS t_idx ON "t" (a)',
        reverse_sql="DROP INDEX CONCURRENTLY IF EXISTS t_idx",
        safety=ADDITIVE,
        reason="declared",
        transactional=False,
    )
    rebuild = Operation(
        kind="rebuild_index",
        table="t",
        key="t:t_idx:rebuild",
        forward_sql="REINDEX INDEX CONCURRENTLY t_idx",
        reverse_sql=None,
        safety=ADDITIVE,
        reason="invalid",
        transactional=False,
    )

    (resumed,) = _APPLY_MODULE.SchemaApplyCommand._resumed_builds(
        [reviewed], [rebuild], set()
    )

    assert resumed.key == "t:t_idx"
    assert resumed.forward_sql == rebuild.forward_sql
    assert resumed.reverse_sql == reviewed.reverse_sql, (
        "the resumed build was recorded with no reverse: rollback cannot drop "
        "the index it created"
    )
