"""
Storage Interface for the Cara framework.

This module defines the contract that any storage driver must implement, specifying required methods
for storage operations.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from typing import BinaryIO, Protocol

from .StoredEntry import StoredEntry


class StorageContract(Protocol):
    """Contract that any storage driver must implement."""

    def put(self, key: str, data: bytes) -> None:
        """Store raw bytes under `key`."""

    def get(self, key: str) -> bytes:
        """
        Retrieve bytes for `key`.

        Raise KeyNotFoundException if not found.
        """

    def open(self, key: str) -> BinaryIO:
        """
        The object under `key` as a seekable binary stream, for a reader that must not hold it
        whole; the caller closes it.

        Raise KeyNotFoundException if not found.
        """

    def put_chunks(self, key: str, chunks: Iterable[bytes]) -> None:
        """Store the bytes `chunks` yields under `key`, all of them or none."""

    def append(self, key: str, data: bytes, *, offset: int, create: bool = False) -> int:
        """
        Write `data` at `offset` of the object under `key` and return the object's size.

        An object shorter than `offset` is left as it is, and one that already holds the range is
        too, so a part sent twice lands once: the returned size says how far the object reaches.
        Only with `create` is an object that is not there made, and then at offset 0 alone.

        Raise KeyNotFoundException if not found.
        """

    def move(self, source: str, target: str) -> None:
        """
        Rename `source` to `target`, replacing what `target` held.

        Raise KeyNotFoundException if `source` is not found.
        """

    def entries(self, prefix: str) -> Iterator[StoredEntry]:
        """Every object below the logical directory `prefix`; nothing when there is none."""

    def drop_cut_short(self, prefix: str, before: float) -> int:
        """
        Delete the writes below `prefix` that were cut short and never became an object, last
        written before `before` (seconds since the epoch); return how many.
        """

    def delete(self, key: str) -> bool:
        """
        Delete `key`.

        Return True if deleted, False if not found.
        """

    def exists(self, key: str) -> bool:
        """Return True if `key` exists, False otherwise."""

    def delete_directory(self, key: str) -> bool:
        """Delete one logical directory and all objects below it."""
