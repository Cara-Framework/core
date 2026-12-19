"""Collection answers around None values, empty collections and missing keys.

* ``each`` wrote the callback's return value back over the item it was given;
* ``sort_by`` / ``sort_by_desc`` / ``where_between`` / ``where_not_between``
  raised ``TypeError`` comparing a None value with a number;
* ``contains(key, None)`` read the None as "no value given", and
  ``contains(callback)`` missed a matching None item;
* ``shift`` / ``pop`` on an empty collection raised ``IndexError``;
* ``unique(key)`` raised on an item without the key and on an unhashable value.
"""

from __future__ import annotations

from types import SimpleNamespace

from cara.support import collect

# --- each ---


def test_each_only_iterates_and_never_replaces_items():
    rows = [{"id": 1}, {"id": 2}]
    seen = []

    def visit(value, key):
        seen.append((key, value["id"]))
        return True  # e.g. ``model.save()``

    result = collect(rows).each(visit)

    assert result.all() == [{"id": 1}, {"id": 2}]
    assert seen == [(0, 1), (1, 2)]


def test_each_stops_on_false():
    seen = []
    collect([1, 2, 3]).each(lambda value, key: seen.append(value) or value != 2)
    assert seen == [1, 2]


# --- sort_by / sort_by_desc ---


def test_sort_by_puts_none_first_ascending():
    rows = [{"d": 2}, {"d": None}, {"d": 1}]
    assert collect(rows).sort_by("d").pluck("d").all() == [None, 1, 2]


def test_sort_by_desc_puts_none_last():
    rows = [{"d": 2}, {"d": None}, {"d": 1}]
    assert collect(rows).sort_by_desc("d").pluck("d").all() == [2, 1, None]


def test_sort_by_a_callable_or_a_wildcard_that_answers_none():
    rows = [{"d": 2}, {"d": None}, {"d": 1}]
    assert collect(rows).sort_by(lambda row: row["d"]).pluck("d").all() == [None, 1, 2]
    nested = [{"p": [{"n": 2}]}, {"p": []}, {"p": [{"n": 1}]}]
    assert [row["p"] for row in collect(nested).sort_by("p.*.n").all()] == [
        [],
        [{"n": 1}],
        [{"n": 2}],
    ]


def test_sort_by_without_a_key_over_none_items():
    assert collect([2, None, 1]).sort_by().all() == [None, 1, 2]
    assert collect([2, None, 1]).sort_by_desc().all() == [2, 1, None]


# --- where_between / where_not_between ---


def test_where_between_treats_none_as_outside_the_range():
    rows = [{"d": 1}, {"d": None}, {"d": 5}]
    assert collect(rows).where_between("d", [0, 2]).all() == [{"d": 1}]
    assert collect(rows).where_not_between("d", [0, 2]).all() == [
        {"d": None},
        {"d": 5},
    ]


# --- contains ---


def test_contains_a_key_with_a_none_value():
    rows = collect([{"deleted_at": None}])
    assert rows.contains("deleted_at", None) is True
    assert rows.doesnt_contain("deleted_at", None) is False
    assert collect([{"deleted_at": "2026-01-01"}]).contains("deleted_at", None) is False


def test_contains_a_callback_that_matches_a_none_item():
    assert collect([None]).contains(lambda item: item is None) is True
    assert collect([1]).contains(lambda item: item is None) is False


def test_contains_with_the_value_omitted_still_checks_membership():
    assert collect([1, 2]).contains(2) is True
    assert collect([1, 2]).contains(3) is False


# --- shift / pop / pull ---


def test_shift_and_pop_on_an_empty_collection_answer_none():
    assert collect([]).shift() is None
    assert collect([]).pop() is None


def test_a_shift_drain_loop_ends_cleanly():
    items = collect([1, 2, 3])
    drained = []
    while (item := items.shift()) is not None:
        drained.append(item)
    assert drained == [1, 2, 3]
    assert items.all() == []


def test_pull_of_a_missing_key_answers_none_and_keeps_the_rest():
    items = collect([1, 2])
    assert items.pull(5) is None
    assert items.all() == [1, 2]
    assert items.pull(0) == 1
    assert items.all() == [2]


# --- unique(key) ---


def test_unique_by_key_over_objects_without_the_attribute():
    first, second = object(), object()
    assert collect([first, second]).unique("id").all() == [first]


def test_unique_by_key_with_unhashable_values():
    rows = [{"tags": ["a"]}, {"tags": ["a"]}, {"tags": ["b"]}]
    assert collect(rows).unique("tags").all() == [{"tags": ["a"]}, {"tags": ["b"]}]


def test_unique_by_key_reads_dot_paths_and_attributes():
    rows = [{"a": {"b": 1}}, {"a": {"b": 1}}, {"a": {"b": 2}}]
    assert collect(rows).unique("a.b").all() == [{"a": {"b": 1}}, {"a": {"b": 2}}]
    models = [SimpleNamespace(id=1), SimpleNamespace(id=1), SimpleNamespace(id=2)]
    assert [m.id for m in collect(models).unique("id").all()] == [1, 2]
