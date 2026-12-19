"""KeyPart."""

from __future__ import annotations


class KeyPart:
    """
    One segment of a key path in query string parsing.

    Examples (``filter[tags][0]``):
    - 'filter' -> KeyPart(name='filter', is_array_key=False)
    - '[tags]' -> KeyPart(name='tags', is_array_key=False)
    - '[0]' -> KeyPart(name='0', is_array_key=True, index=0)
    """

    def __init__(self, name: str, is_array_key: bool = False, index: int = 0):
        self.name = name
        self.is_array_key = is_array_key
        self.index = index

    def __repr__(self) -> str:
        if self.is_array_key:
            return f"KeyPart(name='{self.name}', array[{self.index}])"
        return f"KeyPart(name='{self.name}', object)"
