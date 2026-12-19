"""``JsonCast`` takes a JSON string the driver already decoded as the value it is.

A ``str`` reaching ``JsonCast.get`` is JSON text (the cast's own ``set``
output, SQLite's TEXT). Postgres decodes ``json`` / ``jsonb`` on read, so a
stored JSON string arrives decoded; ``PostgresRowCursor`` hands it over as
``JsonStringValue`` so it is never parsed a second time. The Postgres half is
pinned in ``commons/tests/test_json_cast_string_scalar_postgres.py``.
"""

from __future__ import annotations

import pytest

from cara.eloquent.casts import JsonCast, JsonStringValue


@pytest.mark.parametrize(
    "text", ["2026-10-25T18:00:00Z", "123", "true", "null", '{"a": 1}']
)
def test_a_decoded_json_string_reads_as_itself(text: str) -> None:
    value = JsonCast().get(JsonStringValue(text))

    assert value == text
    assert isinstance(value, str)


@pytest.mark.parametrize("text", ["", "   "])
def test_a_decoded_empty_json_string_is_null_equivalent(text: str) -> None:
    """A legacy row stored as ``'""'`` (the old ``set("")``) reads as ``None``
    on Postgres too, as the same text does from SQLite: empty is
    null-equivalent on both legs, on every driver."""
    assert JsonCast().get(JsonStringValue(text)) is None
    assert JsonCast().get(JsonCast().set(text)) is None
    assert JsonCast().set(JsonStringValue(text)) is None


@pytest.mark.parametrize("text", ["123", '{"a": 1}', "plain words"])
def test_a_decoded_json_string_is_written_back_as_a_json_string(text: str) -> None:
    """Re-saving a value read from the row keeps it a string: ``"123"`` must
    not turn into the number 123 because it looks like JSON text."""
    encoded = JsonCast().set(JsonStringValue(text))

    assert JsonCast().get(encoded) == text


def test_json_text_is_still_decoded() -> None:
    assert JsonCast().get('{"a": 1}') == {"a": 1}
    assert JsonCast().get(JsonCast().set("plain words")) == "plain words"
