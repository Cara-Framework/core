"""``save()`` of a NEW instance persists a column assigned directly on it.

Direct assignment (``m.role = "root"``) is an explicit write, not mass
assignment: the update branch of ``save()`` already writes it with
``ignore_mass_assignment=True`` (``test_model_save_guarded_attributes``). The
create branch handed every value to ``create()`` through the ``__fillable__``
/ ``__guarded__`` filter, so a new row lost the column while ``save()``
answered True. Values a mass door filled in (``first_or_new``) still pass that
filter.
"""

from __future__ import annotations

import sqlite3

import pytest

from cara.configuration import Configuration
from cara.eloquent import DatabaseManager
from cara.eloquent.models.Model import Model
from cara.testing.FacadeSwap import swap


class _Member(Model):
    __table__ = "member"
    __fillable__ = ["name"]
    __timestamps__ = False


@pytest.fixture
def database(tmp_path):
    if not Configuration._instance:
        Configuration.empty()
    path = str(tmp_path / "members.sqlite")
    seed = sqlite3.connect(path)
    seed.execute("CREATE TABLE member(id INTEGER PRIMARY KEY, name TEXT, role TEXT)")
    seed.commit()
    seed.close()
    manager = DatabaseManager(
        "default", {"default": {"driver": "sqlite", "database": path}}
    )
    with swap("DB", manager):
        yield path


def _stored(path: str) -> list[tuple]:
    with sqlite3.connect(path) as connection:
        return connection.execute("SELECT name, role FROM member ORDER BY id").fetchall()


def test_a_directly_assigned_non_fillable_column_is_inserted(database) -> None:
    member = _Member()
    member.name = "Ada"
    member.role = "root"

    assert member.save() is True

    assert _stored(database) == [("Ada", "root")]
    assert member.role == "root"


def test_values_a_mass_door_filled_in_are_still_filtered(database) -> None:
    member = _Member.first_or_new({"name": "Bob"}, {"role": "root"})

    assert member.save() is True

    assert _stored(database) == [("Bob", None)]
