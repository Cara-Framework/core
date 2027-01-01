"""A fill a constraint trigger would refuse asks first whether it has a row to write.

``channel.region`` declares a fill and is guarded by the event log's referee: a change
of it that no event of the same transaction explains raises at commit. A fill explains
nothing, so the plan read clean and the apply stopped on it. One with no row to write
changes nothing: refused on its shape alone, the plan stayed refused after the
application had filled every row.
"""

from __future__ import annotations

import pytest

from cara.schema import LiveSchema, plan

_REFEREE = (
    "CREATE CONSTRAINT TRIGGER channel_event_referee AFTER INSERT OR DELETE OR UPDATE "
    "ON public.channel DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
    "EXECUTE FUNCTION event_referee('channel', 'tenant_id', 'region')"
)


def _model(*, nullable=False, trigger=None, fill=None):
    params = {"length": 30, **(fill or {"backfill_from": "'US'"})}
    if nullable:
        params["nullable"] = True
    return {
        "table": "channel",
        "has_fields_method": True,
        "fields": {
            "id": {"type": "big_increments", "params": {}},
            "region": {"type": "string", "params": params},
        },
        "indexes": [
            {"name": "channel_event_referee", "up": trigger, "down": "-- undo"},
        ]
        if trigger
        else [],
    }


def _live(*, region=True, trigger=None):
    columns = {"id": {"data_type": "bigint", "is_nullable": False, "max_length": None}}
    if region:
        columns["region"] = {
            "data_type": "character varying",
            "is_nullable": True,
            "max_length": 30,
        }
    return LiveSchema(
        tables={"channel": columns},
        checks={},
        indexes={},
        constraint_indexes={},
        constraints={},
        triggers={"channel": {"channel_event_referee"} if trigger else set()},
        relation_kinds={"channel": "BASE TABLE"},
        trigger_definitions={"channel": {"channel_event_referee": trigger}}
        if trigger
        else {},
    )


def _kinds(operations):
    return [op.kind for op in operations if op.table == "channel"]


def _fill(operations):
    [fill] = [op for op in operations if op.kind == "backfill_column"]
    return fill


_ASKED = (
    'SELECT 1 FROM (SELECT NULL) AS absent("region") WHERE EXISTS '
    '(SELECT 1 FROM "channel" WHERE "region" IS NULL)'
)


@pytest.mark.parametrize(
    ("fill", "source"),
    [
        ({"backfill_from": "'US'"}, "backfill_from"),
        ({"default": "US"}, "default"),
    ],
)
def test_a_fill_the_deployed_trigger_judges_asks_the_rows(fill, source):
    """Tightened to NOT NULL: the plan stands, and only a NULL row stops it."""
    operations, refusals, _ = plan(
        [_model(trigger=_REFEREE, fill=fill)], _live(trigger=_REFEREE)
    )

    assert refusals == []
    assert _kinds(operations)[-2:] == ["backfill_column", "set_not_null"]
    asked = _fill(operations)
    assert asked.preflight_sql == _ASKED
    assert asked.preflight_failure.startswith("channel.region ")
    assert f"its {source} would fill" in asked.preflight_failure
    assert "'channel_event_referee'" in asked.preflight_failure
    assert "then plan again" in asked.preflight_failure


def test_a_batched_fill_is_judged_by_the_trigger_the_same_plan_creates():
    """It runs after the triggers, so the one it meets is the declared one. The code
    cannot fill a column that is not there, so the way out is another."""
    model = _model(nullable=True, trigger=_REFEREE)

    operations, refusals, _ = plan([model], _live(region=False))

    assert refusals == []
    asked = _fill(operations)
    assert asked.batch_column == "id"
    assert asked.preflight_sql == _ASKED
    assert "without its backfill_from first" in asked.preflight_failure


def test_only_the_rows_a_fill_covers_are_asked():
    fill = {"backfill_from": "'US'", "backfill_where": "status = 'open'"}
    model = _model(nullable=True, trigger=_REFEREE, fill=fill)

    operations, _, _ = plan([model], _live(region=False))

    assert "\"region\" IS NULL AND (status = 'open')" in _fill(operations).preflight_sql


def test_a_fill_that_runs_before_the_trigger_learns_the_column_stays():
    """A NOT NULL addition fills in one statement, ahead of the renewed trigger;
    the deployed one does not name a column that did not exist."""
    before = _REFEREE.replace(", 'region'", ", 'status'")

    operations, refusals, _ = plan(
        [_model(trigger=_REFEREE)], _live(region=False, trigger=before)
    )

    assert refusals == []
    assert _fill(operations).preflight_sql is None


def test_a_trigger_that_judges_nothing_refuses_nothing():
    """A plain trigger may be told column names to build a value from them."""
    plain = (
        "CREATE TRIGGER channel_words BEFORE INSERT OR UPDATE ON public.channel "
        "FOR EACH ROW EXECUTE FUNCTION tsvector_update_trigger('words', 'region')"
    )
    inserts = _REFEREE.replace("INSERT OR DELETE OR UPDATE", "INSERT")

    for trigger in (plain, inserts):
        operations, refusals, _ = plan([_model()], _live(trigger=trigger))
        assert refusals == []
        assert _kinds(operations) == ["backfill_column", "set_not_null"]
        assert _fill(operations).preflight_sql is None
