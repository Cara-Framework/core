"""
Query String Parser Utility.

This module provides a utility class for parsing query strings with support for nested data
structures, arrays, and Laravel-style bracket notation.
"""

from __future__ import annotations

import re
from collections import defaultdict
from typing import Any
from urllib.parse import unquote_plus

from .KeyPart import KeyPart

# Upper bound on list PADDING per parse. An index past the end of its
# list (``tags[3]`` before ``tags[0..2]``) pads the gap so the value
# lands at its position — allocation no input byte pays for. A
# per-segment cap alone still let one chained key
# (``a[10000]a[10000]...``) or many keys (``k0[10000]=1&k1[10000]=1``)
# allocate 10k slots per segment: a 15 KB query cost ~1.4 GB before
# routing. One budget per parse bounds the total; an index whose gap
# exceeds what is left is kept as an object key (``{'5000': x}``), so
# the cost stays linear in the input.
_MAX_PAD_SLOTS = 1_000

# A longer digit run is an object key, never a list position: no body
# under the request size limit holds a billion list entries.
_MAX_INDEX_DIGITS = 9


class QueryStringParser:
    """
    Utility class for parsing query strings into nested data structures.

    Supports Laravel-style bracket notation for arrays and nested objects:
    - foo[bar]=baz -> {'foo': {'bar': 'baz'}}
    - items[]=a&items[]=b -> {'items': ['a', 'b']}
    - tags[0]=python&tags[1]=web -> {'tags': ['python', 'web']}
    """

    def parse(self, query_string: str) -> dict[str, Any]:
        """
        Parse query string into nested data structure.

        Args:
            query_string: Raw query string from URL

        Returns:
            Parsed data as nested dictionary
        """
        if not query_string:
            return {}

        # Split into key-value pairs
        pairs = []
        for pair in query_string.split("&"):
            if "=" in pair:
                key, value = pair.split("=", 1)
                # URL decode key and value
                key = unquote_plus(key)
                value = unquote_plus(value)
                pairs.append((key, value))

        # Group values by key
        flat_dict = defaultdict(list)
        for key, value in pairs:
            flat_dict[key].append(value)

        # Process array notation and single values
        processed_dict: dict[str, Any] = {}
        for key, values in flat_dict.items():
            if key.endswith("[]"):
                # Array syntax: key[] => always store as list
                processed_dict[key] = values
            else:
                # Single value takes the first item
                processed_dict[key] = values[0]

        # Parse nested structures
        return self._parse_nested_input(processed_dict)

    def _parse_nested_input(self, flat_dict: dict[str, Any]) -> dict[str, Any]:
        """
        Parse flat dictionary with bracket notation into nested structure.

        Converts:
            {'foo[bar]': 'baz'} -> {'foo': {'bar': 'baz'}}
            {'items[]': ['a','b']} -> {'items': ['a', 'b']}
            {'tag[]': 'python'} -> {'tag': ['python']}
            {'users[0][name]': 'John'} -> {'users': [{'name': 'John'}]}

        Args:
            flat_dict: Flat dictionary with bracket notation

        Returns:
            Nested dictionary structure
        """
        result: dict[str, Any] = {}

        pad_budget = _MAX_PAD_SLOTS
        for key, value in flat_dict.items():
            pad_budget = self._set_nested_value(result, key, value, pad_budget)

        return result

    def _set_nested_value(
        self, result: dict[str, Any], key: str, value: Any, pad_budget: int
    ) -> int:
        """
        Set a nested value in the result dictionary based on the key path.

        Every segment after the first says what its PARENT holds, by one
        rule at any depth: a numeric segment makes the parent a list, a named
        one an object. ``filter[tags][0]`` puts ``tags`` in a list and
        ``a[0][1]`` makes ``a[0]`` one; the old pair-at-a-time walk read
        those later indexes as object keys (``{'0': 'a'}``), so the same
        list was a list or a dict depending on its depth.

        Args:
            result: Target dictionary to set value in
            key: Key path (may contain bracket notation)
            value: Value to set
            pad_budget: List padding slots this parse may still allocate

        Returns:
            The padding budget left after this key
        """
        parts = self._parse_key_path(key)
        if not parts:
            return pad_budget

        # A trailing ``[]`` (``None`` here): the value joins the list there.
        steps: list[KeyPart | None] = list(parts[1:])
        if key.endswith("[]"):
            steps.append(None)

        # Walk the path. Every step guards against a TYPE CONFLICT with an
        # earlier key: a crafted query like ``?a=1&a[b]=2`` used to descend
        # into the string "1" and blow up with an unhandled TypeError on
        # assignment — a 500 on any endpoint. Conflicting structure is
        # replaced (last key wins, PHP/Laravel semantics), never assigned
        # into.
        container: dict[str, Any] | list[Any] = result
        slot: str | int | None = parts[0].name
        for step in steps:
            existing = self._child(container, slot)
            if step is None:
                child: dict[str, Any] | list[Any] = (
                    existing if isinstance(existing, list) else []
                )
                next_slot: str | int | None = None
            elif step.is_array_key and (
                self._padding_for(existing, step.index) <= pad_budget
            ):
                pad_budget -= self._padding_for(existing, step.index)
                child = existing if isinstance(existing, list) else []
                next_slot = step.index
            else:
                # A named segment, or an index past the padding budget
                # (_MAX_PAD_SLOTS), which is an object key.
                child = existing if isinstance(existing, dict) else {}
                next_slot = str(step.index) if step.is_array_key else step.name
            self._place(container, slot, child, filler=dict)
            container, slot = child, next_slot

        if slot is None:
            # Array notation without index (key[])
            if isinstance(value, list):
                container.extend(value)
            else:
                container.append(value)
        elif (
            isinstance(container, dict)
            and isinstance(container.get(slot), dict)
            and isinstance(value, dict)
        ):
            container[slot].update(value)
        else:
            self._place(container, slot, value, filler=None)

        return pad_budget

    @staticmethod
    def _padding_for(existing: Any, index: int) -> int:
        """Return the filler slots placing ``index`` in ``existing`` costs."""
        length = len(existing) if isinstance(existing, list) else 0
        return max(0, index - length)

    @staticmethod
    def _child(container: dict[str, Any] | list[Any], slot: str | int) -> Any:
        """Return what ``container`` holds at ``slot`` (None when nothing)."""
        if isinstance(container, list):
            return container[slot] if slot < len(container) else None
        return container.get(slot)

    @staticmethod
    def _place(
        container: dict[str, Any] | list[Any],
        slot: str | int,
        value: Any,
        *,
        filler: type[dict] | None,
    ) -> None:
        """Put ``value`` at ``slot``; a list is padded up to it first.

        Padding on the way down is an empty object per gap (``tags[2][x]``),
        at the end a ``None`` (``tags[2]=x``). The budget was charged when the
        list was chosen.
        """
        if isinstance(container, list):
            while len(container) <= slot:
                container.append(filler() if filler is not None else None)
        container[slot] = value

    def _parse_key_path(self, key: str) -> list[KeyPart]:
        """
        Parse a key path into its segments, one ``KeyPart`` each.

        Args:
            key: Key path like 'foo[bar][0][baz]' or 'items[]'

        Returns:
            The base name, then one part per later segment: a list position
            (``is_array_key``) or an object key
        """
        parts: list[KeyPart] = []

        # Trailing array notation (key[]): strip it and parse the base
        # normally — treating the whole base as ONE part swallowed any
        # nesting (``filters[brand][]`` stayed a literal 'filters[brand]'
        # top-level key). The trailing [] itself is applied by
        # _set_nested_value via ``key.endswith("[]")``.
        if key.endswith("[]"):
            key = key[:-2]
            if not key:
                return parts

        # A name, then a run of [segment] groups; every segment is read by
        # the same rule wherever it stands. Text between groups
        # (``a[0]b``) is a named segment, as is anything after a stray
        # bracket.
        for match in re.finditer(r"\[([^\[\]]*)\]|([^\[\]]+)", key):
            segment, bare = match.group(1), match.group(2)
            if bare is not None:
                parts.append(KeyPart(bare, is_array_key=False))
            elif not parts:
                # A key that opens with a bracket names its base inside it.
                if segment:
                    parts.append(KeyPart(segment, is_array_key=False))
            elif segment == "":
                # Empty brackets mid-path: the list's first position.
                parts.append(KeyPart(segment, is_array_key=True, index=0))
            elif (
                segment.isascii()
                and segment.isdigit()
                and len(segment) <= _MAX_INDEX_DIGITS
            ):
                # Numeric index. ASCII only and length-capped: ``isdigit``
                # also accepts digits ``int`` rejects (``a[²]``), and
                # ``int`` refuses 4300+ digits — both raised ValueError
                # before routing. A large index costs nothing here;
                # padding is budgeted where it is allocated.
                parts.append(KeyPart(segment, is_array_key=True, index=int(segment)))
            else:
                # Non-numeric segment: an object key
                parts.append(KeyPart(segment, is_array_key=False))

        return parts
