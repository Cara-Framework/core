"""A text field publishes the cap it enforces.

A value past ``TreeField.max_length`` is refused at parse, which invalidates
the whole filter tree — the table answered "address or filters aren't valid"
for a 121-character SKU (dashboard night sweep STRESS-03, 2026-12-04). The
cap was enforced but never published, so the value editor could not stop at
it. ``describe()`` now states it as ``max_length``, the one number both sides
read.
"""

from __future__ import annotations

import json

import pytest

from cara.exceptions import FilterTreeError
from cara.filtering import FilterTree, TreeField, TreeSchema


def _field(**kwargs) -> TreeField:
    return TreeField("sku", "text", column="sku", **kwargs)


def test_a_text_field_publishes_its_cap():
    assert _field(max_length=120).describe()["max_length"] == 120


def test_a_text_field_publishes_the_default_cap():
    field = _field()
    assert field.describe()["max_length"] == field.max_length


def test_only_text_fields_publish_a_cap():
    number = TreeField("price", "number", column="price")
    assert "max_length" not in number.describe()


def test_the_published_cap_is_the_one_the_parse_enforces():
    field = _field(max_length=120)
    schema = TreeSchema("tests.text_cap", (field,))
    cap = field.describe()["max_length"]

    def parse(value: str) -> FilterTree:
        return FilterTree.parse(
            json.dumps([{"f": "sku", "o": "contains", "v": [value]}]), schema
        )

    parse("x" * cap)
    with pytest.raises(FilterTreeError):
        parse("x" * (cap + 1))
