"""A keyed collection walks its VALUES (the rule ``first()`` / ``last()`` kept).

``group_by`` / ``key_by`` / ``count_by`` / ``map_with_keys`` / ``pluck(col, key)``
answer a dict-backed Collection. Iterating it yielded the KEYS, so every method
built on iteration worked on the keys: ``to_array()`` of ``key_by`` lost the
rows, ``group_by(...).map(len)`` measured the key strings, ``count_by().sum()``
raised, ``count_by().max()`` answered the largest key, ``transform`` raised,
``take`` / ``sole`` raised KeyError. ``keys()`` and item access keep the keys.
"""

from __future__ import annotations

import json

import pytest

from cara.eloquent.casts.CollectionCast import CollectionCast
from cara.support import Collection, collect

ROWS = [
    {"id": 1, "s": "a", "v": 10},
    {"id": 2, "s": "b", "v": 20},
    {"id": 3, "s": "a", "v": 30},
]


def keyed():
    return collect(ROWS).key_by("id")


# --- serialization keeps the keys and the values ---


def test_to_array_of_a_keyed_collection_answers_the_keyed_rows():
    assert keyed().to_array() == {1: ROWS[0], 2: ROWS[1], 3: ROWS[2]}


def test_serialize_of_a_keyed_collection_serializes_each_value():
    class Row:
        def __init__(self, n):
            self.n = n
            self.appends = None

        def set_appends(self, appends):
            self.appends = appends

        def serialize(self):
            return {"n": self.n, "appends": self.appends}

    grouped = Collection({"x": Row(1), "y": Row(2)}).set_appends(["label"])

    assert grouped.serialize() == {
        "x": {"n": 1, "appends": ["label"]},
        "y": {"n": 2, "appends": ["label"]},
    }


def test_to_json_of_a_keyed_collection_is_an_object_of_rows():
    assert json.loads(keyed().to_json()) == {
        "1": ROWS[0],
        "2": ROWS[1],
        "3": ROWS[2],
    }


def test_a_list_collection_still_serializes_to_a_list():
    assert collect(ROWS).to_array() == ROWS


def test_collection_cast_refuses_a_keyed_collection_instead_of_storing_its_keys():
    with pytest.raises(TypeError):
        CollectionCast().set(keyed())


# --- iteration and the methods built on it walk the values ---


def test_iterating_a_keyed_collection_yields_its_values():
    assert list(keyed()) == ROWS
    assert ROWS[1] in keyed()
    assert 2 not in keyed()


def test_map_over_groups_sees_each_group():
    grouped = collect(ROWS).group_by("s")

    assert grouped.map(len).all() == [2, 1]


def test_filter_and_reject_see_the_values():
    assert keyed().filter(lambda row: row["v"] > 15).all() == ROWS[1:]
    assert keyed().reject(lambda row: row["v"] > 15).all() == ROWS[:1]


def test_aggregates_of_count_by_measure_the_counts():
    counts = collect(ROWS).count_by("s")

    assert counts.all() == {"a": 2, "b": 1}
    assert counts.sum() == 3
    assert counts.max() == 2
    assert counts.min() == 1
    assert counts.avg() == 1.5
    assert counts.median() == 1.5


def test_keyed_aggregates_by_key_read_the_rows():
    assert keyed().sum("v") == 60
    assert keyed().avg("v") == 20
    assert keyed().max("v") == 30


def test_pluck_reads_the_values():
    assert keyed().pluck("v").all() == [10, 20, 30]
    assert keyed().pluck("v", "s").all() == {"a": 30, "b": 20}


def test_take_skip_slice_and_chunk_walk_the_values():
    assert keyed().take(1).all() == ROWS[:1]
    assert keyed().take(-1).all() == ROWS[-1:]
    assert keyed().skip(2).all() == ROWS[2:]
    assert keyed().slice(1, 1).all() == ROWS[1:2]
    assert [chunk.all() for chunk in keyed().chunk(2)] == [ROWS[:2], ROWS[2:]]


def test_sole_of_a_single_keyed_item_answers_the_value():
    assert collect(ROWS[:1]).key_by("id").sole() == ROWS[0]


def test_where_and_unique_walk_the_values():
    assert keyed().where("s", "a").all() == [ROWS[0], ROWS[2]]
    assert keyed().unique("s").all() == ROWS[:2]
    assert Collection({"x": 1, "y": 1, "z": 2}).unique().all() == [1, 2]


def test_count_by_over_a_keyed_collection_counts_the_values():
    assert Collection({"x": "red", "y": "red", "z": "blue"}).count_by().all() == {
        "red": 2,
        "blue": 1,
    }


def test_sort_by_answers_the_values_in_order():
    assert keyed().sort_by_desc("v").pluck("id").all() == [3, 2, 1]


def test_values_answers_the_values():
    assert keyed().values().all() == ROWS


# --- in-place rewrites and keyed access keep the keys ---


def test_transform_rewrites_each_value_under_its_key():
    items = Collection({"a": 1, "b": 2})

    assert items.transform(lambda value: value * 10).all() == {"a": 10, "b": 20}


def test_each_hands_each_value_with_its_key():
    seen = []
    keyed().each(lambda row, key: seen.append((key, row["v"])))

    assert seen == [(1, 10), (2, 20), (3, 30)]


def test_search_answers_the_key_of_the_match():
    assert Collection({"x": 1, "y": 2}).search(2) == "y"
    assert collect([5, 6]).search(6) == 1


def test_reverse_and_sort_reorder_and_keep_the_keys():
    assert Collection({"a": 2, "b": 1}).reverse().all() == {"b": 1, "a": 2}
    assert list(Collection({"a": 2, "b": 1, "c": 3}).sort().all().items()) == [
        ("b", 1),
        ("a", 2),
        ("c", 3),
    ]


def test_pop_and_shift_remove_the_last_and_first_value():
    items = Collection({"a": 1, "b": 2, "c": 3})

    assert items.pop() == 3
    assert items.shift() == 1
    assert items.all() == {"b": 2}
    assert Collection({}).pop() is None and Collection({}).shift() is None


def test_keys_and_item_access_keep_the_keys():
    assert keyed().keys().all() == [1, 2, 3]
    assert keyed()[2] == ROWS[1]
    assert keyed().get(3) == ROWS[2]
    assert keyed().has(1, 3)
