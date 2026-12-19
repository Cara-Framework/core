"""``Sleep.async_sleep`` honours a unit; ``data_set(overwrite=False)`` keeps falsy values.

* ``await Sleep.for_(250).async_sleep()`` had no unit: meant as milliseconds it
  slept 250 seconds, and the documented ``.seconds().async_sleep()`` chain
  blocked the loop and then raised ``AttributeError``;
* ``data_set(d, key, v, overwrite=False)`` overwrote an existing 0 / "" /
  False and, when it did keep a value, returned None instead of ``d``.
"""

from __future__ import annotations

import asyncio

import pytest

from cara.support import Sleep
from cara.support.Structures import data_set


@pytest.fixture
def faked_sleep():
    Sleep.fake()
    yield
    Sleep.fake(False)


@pytest.mark.parametrize(
    ("duration", "unit", "seconds"),
    [
        (250, "milliseconds", 0.25),
        (2, "seconds", 2.0),
        (3, "minutes", 180.0),
        (500, "microseconds", 0.0005),
    ],
)
def test_async_sleep_converts_its_unit(faked_sleep, duration, unit, seconds):
    asyncio.run(Sleep.for_(duration).async_sleep(unit))
    assert Sleep.recorded() == [pytest.approx(seconds)]


def test_async_sleep_defaults_to_seconds(faked_sleep):
    asyncio.run(Sleep.for_(2).async_sleep())
    assert Sleep.recorded() == [2.0]


def test_async_and_blocking_sleeps_agree_on_units(faked_sleep):
    Sleep.for_(250).milliseconds()
    asyncio.run(Sleep.for_(250).async_sleep("milliseconds"))
    assert Sleep.recorded() == [0.25, 0.25]


def test_an_unknown_unit_is_refused(faked_sleep):
    with pytest.raises(ValueError):
        asyncio.run(Sleep.for_(1).async_sleep("hours"))
    Sleep.assert_never_slept()


@pytest.mark.parametrize("existing", [0, "", False, None])
def test_data_set_without_overwrite_keeps_an_existing_falsy_value(existing):
    dictionary = {"a": existing}
    assert data_set(dictionary, "a", 5, overwrite=False) is dictionary
    assert dictionary == {"a": existing}


def test_data_set_without_overwrite_keeps_a_nested_value_and_fills_a_missing_one():
    dictionary = {"a": {"b": 0}}
    assert data_set(dictionary, "a.b", 5, overwrite=False) is dictionary
    assert data_set(dictionary, "a.c", 7, overwrite=False) is dictionary
    assert dictionary == {"a": {"b": 0, "c": 7}}


def test_data_set_overwrites_by_default():
    dictionary = {"a": 0}
    assert data_set(dictionary, "a", 5) is dictionary
    assert dictionary == {"a": 5}
