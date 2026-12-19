"""``get_attribute`` / ``all_attributes`` / ``serialize`` resolve a cast the way
an attribute read does: through the cast registry.

``_cast_attribute`` used to look the cast name up in a second, hand-kept map
(``Model.__internal_cast_map__``) that lacked ``integer``, ``boolean``,
``time``, ``token`` and every cast a product registers (``sealed_text``...).
A miss fell through to ``cast_name(value)``: ``TypeError: 'str' object is not
callable`` from ``get_attribute``, ``all_attributes`` and so from ``save()``
of a new instance, while ``serialize`` logged a warning per attribute per row
and emitted the uncast value.
"""

from __future__ import annotations

import logging
from decimal import Decimal

import pytest

from cara.eloquent import DatabaseManager
from cara.eloquent.casts import BaseCast, cast_registry, register_cast
from cara.eloquent.models.Model import Model
from cara.testing.FacadeSwap import swap


@pytest.fixture(scope="module", autouse=True)
def _register_memory_connection():
    """Instantiating a model validates its connection; no query is executed."""
    manager = DatabaseManager(
        "app", {"app": {"driver": "sqlite", "database": ":memory:"}}
    )
    with swap("DB", manager):
        yield


class _Shouting(BaseCast):
    """A product-registered cast: the framework's own map never knew it."""

    def get(self, value):
        return None if value is None else str(value).upper()

    def set(self, value):
        return None if value is None else str(value).lower()


@pytest.fixture
def _shouting_cast():
    register_cast("test_shouting", _Shouting)
    yield
    cast_registry._casts.pop("test_shouting", None)
    cast_registry._instances.clear()


class _Row(Model):
    __table__ = "rows"
    __casts__ = {
        "quantity": "integer",
        "active": "boolean",
        "price": "decimal:2",
        "meta": "json",
    }


class _Loud(Model):
    __table__ = "loud"
    __casts__ = {"name": "test_shouting"}


def test_registry_cast_names_read_through_get_attribute() -> None:
    row = _Row()
    row.quantity = "5"
    row.active = 1
    row.price = "9.5"
    row.meta = {"a": 1}

    assert row.get_attribute("quantity") == 5
    assert row.get_attribute("active") is True
    assert row.get_attribute("price") == Decimal("9.50")
    assert row.get_attribute("meta") == {"a": 1}


def test_all_attributes_agrees_with_attribute_reads() -> None:
    row = _Row.hydrate({"id": 1, "quantity": 3, "active": 0, "price": "1.20"})

    values = row.all_attributes()

    assert values["quantity"] == row.quantity == 3
    assert values["active"] is row.active is False
    assert values["price"] == row.price == Decimal("1.20")


def test_serialize_casts_without_a_warning(caplog: pytest.LogCaptureFixture) -> None:
    row = _Row.hydrate({"id": 1, "quantity": 3, "active": 1})

    with caplog.at_level(logging.WARNING, logger="cara.eloquent.models"):
        data = row.serialize()

    assert data["quantity"] == 3
    assert data["active"] is True
    assert not [r for r in caplog.records if "cast failed" in r.getMessage()]


def test_a_registered_product_cast_reads_through_get_attribute(_shouting_cast) -> None:
    row = _Loud.hydrate({"id": 1, "name": "quiet"})

    assert row.name == "QUIET"
    assert row.get_attribute("name") == "QUIET"
    assert row.all_attributes()["name"] == "QUIET"
