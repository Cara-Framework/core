"""``serialize`` / ``to_array`` / ``to_json`` apply ``__hidden__`` and
``__visible__`` to everything they emit: columns, loaded relations and
``__appends__``.

The visibility filter ran over the columns only; relations and appended
accessors were added afterwards, unfiltered, so a relation or an accessor
named in ``__hidden__`` was still emitted (Laravel's ``toArray`` hides it).
"""

from __future__ import annotations

import json

import pytest

from cara.eloquent import DatabaseManager
from cara.eloquent.models.Model import Model
from cara.testing.FacadeSwap import swap


@pytest.fixture(scope="module", autouse=True)
def _register_memory_connection():
    manager = DatabaseManager(
        "app", {"app": {"driver": "sqlite", "database": ":memory:"}}
    )
    with swap("DB", manager):
        yield


class _Token(Model):
    __table__ = "token"


class _Account(Model):
    __table__ = "account"
    __hidden__ = ["password", "tokens", "recovery_hint"]
    __appends__ = ["recovery_hint", "display_name"]

    def get_recovery_hint_attribute(self, _value):
        return "the first pet"

    def get_display_name_attribute(self, _value):
        return f"@{self.name}"


class _Card(Model):
    __table__ = "card"
    __visible__ = ["id", "display_name"]
    __appends__ = ["display_name", "secret"]

    def get_display_name_attribute(self, _value):
        return "card"

    def get_secret_attribute(self, _value):
        return "do not show"


def _account() -> _Account:
    account = _Account.hydrate({"id": 1, "name": "ada", "password": "hash"})
    account.add_relation({"tokens": [_Token.hydrate({"id": 9, "value": "t"})]})
    return account


def test_a_hidden_relation_and_a_hidden_append_are_not_emitted() -> None:
    data = _account().serialize()

    assert data == {"id": 1, "name": "ada", "display_name": "@ada"}


def test_to_json_emits_what_serialize_emits() -> None:
    assert json.loads(_account().to_json()) == {
        "id": 1,
        "name": "ada",
        "display_name": "@ada",
    }


def test_visible_whitelists_relations_and_appends_too() -> None:
    card = _Card.hydrate({"id": 4, "number": "4111"})
    card.add_relation({"owner": _Token.hydrate({"id": 2})})

    assert card.serialize() == {"id": 4, "display_name": "card"}
