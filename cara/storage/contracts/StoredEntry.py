"""One object of a storage listing."""

from __future__ import annotations

from typing import NamedTuple


class StoredEntry(NamedTuple):
    """One stored object as a listing names it."""

    key: str
    size: int
    #: Seconds since the epoch of its last write.
    modified_at: float
