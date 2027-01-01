"""``minting_public_ids``: a block names its own rows, nothing outside does.

A demo or fixture rebuilt from empty gives the same row the same id, so a link
to it survives. The prefix stays the model's; two threads (or tasks) never see
each other's block; the default is a new ULID, as before.
"""

from __future__ import annotations

import threading

import pytest

from cara.eloquent import minting_public_ids
from cara.eloquent.concerns import MakesPublicId
from cara.support.PublicIds import is_public_id


class _Shelf(MakesPublicId):
    __public_id_prefix__ = "SHF"


def test_the_block_mints_and_the_prefix_stays_the_models() -> None:
    asked: list[type] = []

    def mint(model: type) -> str:
        asked.append(model)
        return f"{len(asked):026d}"

    with minting_public_ids(mint):
        first, second = _Shelf.generate_public_id(), _Shelf.generate_public_id()

    assert first == "SHF" + "1".zfill(26)
    assert second == "SHF" + "2".zfill(26)
    assert asked == [_Shelf, _Shelf]


def test_outside_a_block_every_id_is_new() -> None:
    with minting_public_ids(lambda _model: "0" * 26):
        pass
    with pytest.raises(RuntimeError), minting_public_ids(lambda _model: "0" * 26):
        raise RuntimeError("the build failed")

    ids = {_Shelf.generate_public_id() for _ in range(50)}
    assert len(ids) == 50
    assert all(is_public_id(value, "SHF") for value in ids)


def test_another_thread_does_not_see_the_block() -> None:
    seen: list[str] = []
    with minting_public_ids(lambda _model: "0" * 26):
        thread = threading.Thread(target=lambda: seen.append(_Shelf.generate_public_id()))
        thread.start()
        thread.join()
    assert seen != ["SHF" + "0" * 26]
