from __future__ import annotations

import os
import stat
import threading

import pytest

from cara.exceptions import KeyNotFoundException, StorageException
from cara.storage.drivers import FileDriver


def test_keys_keep_their_directory_structure_and_extension(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))

    driver.put("imports/7/IMP123.csv", b"sku,title\nA,Alpha\n")

    stored = tmp_path / "store" / "imports" / "7" / "IMP123.csv"
    assert stored.read_bytes() == b"sku,title\nA,Alpha\n"
    assert driver.get("imports/7/IMP123.csv") == stored.read_bytes()
    assert not list((tmp_path / "store").rglob("*.bin"))


def test_hierarchical_keys_do_not_collapse_into_filename_collisions(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))

    driver.put("imports/a_b.csv", b"flat")
    driver.put("imports/a/b.csv", b"nested")

    assert driver.get("imports/a_b.csv") == b"flat"
    assert driver.get("imports/a/b.csv") == b"nested"


@pytest.mark.parametrize(
    "key",
    ("", ".", "../outside.csv", "imports/../../outside.csv", r"..\outside.csv"),
)
def test_unsafe_keys_cannot_escape_the_storage_root(tmp_path, key: str) -> None:
    driver = FileDriver(str(tmp_path / "store"))

    with pytest.raises(StorageException):
        driver.put(key, b"nope")

    assert not (tmp_path / "outside.csv").exists()


def test_symlinked_directory_cannot_escape_the_storage_root(tmp_path) -> None:
    root = tmp_path / "store"
    outside = tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    (root / "linked").symlink_to(outside, target_is_directory=True)
    driver = FileDriver(str(root))

    with pytest.raises(StorageException):
        driver.put("linked/escape.csv", b"nope")

    assert not (outside / "escape.csv").exists()


def test_delete_prunes_empty_key_directories(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))
    driver.put("imports/7/IMP123.csv", b"payload")

    assert driver.delete("imports/7/IMP123.csv") is True
    assert driver.delete("imports/7/IMP123.csv") is False
    assert not (tmp_path / "store" / "imports").exists()


def test_delete_directory_is_scoped_below_the_storage_root(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))
    driver.put("imports/7/a.csv", b"a")
    driver.put("exports/7/b.csv", b"b")

    assert driver.delete_directory("imports") is True
    assert driver.delete_directory("imports") is False
    assert driver.get("exports/7/b.csv") == b"b"

    with pytest.raises(StorageException):
        driver.delete_directory(".")


def test_a_failed_overwrite_leaves_the_stored_object_untouched(tmp_path) -> None:
    # ``open(key, "wb")`` truncated the key before the write could fail.
    driver = FileDriver(str(tmp_path / "store"))
    driver.put("photos/1.jpg", b"ORIGINAL")

    with pytest.raises(StorageException):
        driver.put("photos/1.jpg", "not bytes")  # type: ignore[arg-type]

    assert driver.get("photos/1.jpg") == b"ORIGINAL"
    assert [p.name for p in (tmp_path / "store" / "photos").iterdir()] == ["1.jpg"]


def test_a_reader_never_sees_a_half_written_overwrite(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))
    payloads = (b"a" * 4_000_000, b"b" * 4_000_000)
    driver.put("photos/1.jpg", payloads[0])
    seen: list[bytes] = []
    done = threading.Event()

    def read() -> None:
        while not done.is_set():
            seen.append(driver.get("photos/1.jpg"))

    reader = threading.Thread(target=read)
    reader.start()
    try:
        for turn in range(40):
            driver.put("photos/1.jpg", payloads[turn % 2])
    finally:
        done.set()
        reader.join()

    assert seen
    assert all(body in payloads for body in seen)


def test_put_survives_its_directory_being_pruned_by_a_concurrent_delete(
    tmp_path, monkeypatch
) -> None:
    driver = FileDriver(str(tmp_path / "store"))
    real_open = os.open
    pruned = []

    def open_after_a_prune(path, flags, mode=0o777, **kwargs):
        if not pruned:
            # What ``delete`` of the last sibling does between put's
            # ``makedirs`` and its create.
            pruned.append(path)
            os.rmdir(os.path.dirname(path))
        return real_open(path, flags, mode, **kwargs)

    monkeypatch.setattr(os, "open", open_after_a_prune)

    driver.put("imports/7/new.csv", b"payload")

    assert pruned
    assert driver.get("imports/7/new.csv") == b"payload"


def test_put_keeps_default_and_existing_permissions(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))
    umask = os.umask(0)
    os.umask(umask)

    driver.put("public/a.txt", b"one")
    stored = tmp_path / "store" / "public" / "a.txt"
    assert stat.S_IMODE(stored.stat().st_mode) == 0o666 & ~umask

    stored.chmod(0o640)
    driver.put("public/a.txt", b"two")
    assert stat.S_IMODE(stored.stat().st_mode) == 0o640
    assert stored.read_bytes() == b"two"


def test_a_key_deleted_while_it_is_read_is_not_found_not_a_read_failure(
    tmp_path, monkeypatch
) -> None:
    """A photo released (``ReleaseStoredPhotosJob``) between a reader's lookup
    and its open is simply gone: the contract's "not found", never a
    ``StorageException`` that a door turns into a 5xx."""
    import builtins

    driver = FileDriver(str(tmp_path / "store"))
    driver.put("photos/7/a.jpg", b"jpeg")
    stored = tmp_path / "store" / "photos" / "7" / "a.jpg"
    real_open = builtins.open

    def open_after_a_delete(path, *args, **kwargs):
        if os.path.realpath(path) == os.path.realpath(stored) and stored.exists():
            stored.unlink()
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", open_after_a_delete)

    with pytest.raises(KeyNotFoundException):
        driver.get("photos/7/a.jpg")


def test_a_key_under_a_file_is_not_found(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))
    driver.put("photos/a.jpg", b"jpeg")

    with pytest.raises(KeyNotFoundException):
        driver.get("photos/a.jpg/b.jpg")
    assert driver.delete("photos/a.jpg/b.jpg") is False


def test_a_delete_that_loses_the_race_answers_already_gone(tmp_path, monkeypatch) -> None:
    driver = FileDriver(str(tmp_path / "store"))
    driver.put("photos/7/a.jpg", b"jpeg")
    stored = tmp_path / "store" / "photos" / "7" / "a.jpg"
    real_remove = os.remove

    def remove_after_a_rival(path, *args, **kwargs):
        if os.path.realpath(path) == os.path.realpath(stored) and stored.exists():
            stored.unlink()
        return real_remove(path, *args, **kwargs)

    monkeypatch.setattr(os, "remove", remove_after_a_rival)

    assert driver.delete("photos/7/a.jpg") is False


def test_a_stream_reads_the_object_without_holding_it(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))
    driver.put("imports/7/a.csv", b"sku,title\nA,Alpha\n")

    with driver.open("imports/7/a.csv") as stream:
        assert stream.readline() == b"sku,title\n"
        stream.seek(0)
        assert stream.read() == b"sku,title\nA,Alpha\n"
    with pytest.raises(KeyNotFoundException):
        driver.open("imports/7/none.csv")


def test_chunks_land_together_or_not_at_all(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))
    driver.put_chunks("a/b.csv", (piece for piece in (b"one,", b"two")))
    assert driver.get("a/b.csv") == b"one,two"

    def broken():
        yield b"half"
        raise ValueError("the source failed")

    with pytest.raises(ValueError, match="the source failed"):
        driver.put_chunks("a/b.csv", broken())
    assert driver.get("a/b.csv") == b"one,two"
    assert [entry.key for entry in driver.entries("a")] == ["a/b.csv"]


def test_a_part_sent_twice_lands_once(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))

    assert driver.append("up/x.part", b"abc", offset=0, create=True) == 3
    assert driver.append("up/x.part", b"abc", offset=0) == 3
    assert driver.append("up/x.part", b"def", offset=3) == 6
    # The retry of a part whose answer was lost, and a part that skips one.
    assert driver.append("up/x.part", b"def", offset=3) == 6
    assert driver.append("up/x.part", b"zzz", offset=9) == 6
    assert driver.get("up/x.part") == b"abcdef"
    # Only ``create`` makes an object, and only from its first byte.
    for offset, create in ((0, False), (3, False), (3, True)):
        with pytest.raises(KeyNotFoundException):
            driver.append("up/none.part", b"abc", offset=offset, create=create)
    assert [entry.key for entry in driver.entries("up")] == ["up/x.part"]


def test_a_part_cut_short_is_finished_by_the_same_part(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))
    driver.append("up/x.part", b"abcd", offset=0, create=True)

    assert driver.append("up/x.part", b"cdef", offset=2) == 6
    assert driver.get("up/x.part") == b"abcdef"


def test_a_move_replaces_the_target_and_leaves_no_source(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))
    driver.put("up/x.csv", b"new")
    driver.put("imports/7/a.csv", b"old")

    driver.move("up/x.csv", "imports/7/a.csv")

    assert driver.get("imports/7/a.csv") == b"new"
    assert not driver.exists("up/x.csv")
    with pytest.raises(KeyNotFoundException):
        driver.move("up/x.csv", "imports/7/a.csv")
    with pytest.raises(StorageException):
        driver.move("imports/7/a.csv", "../outside.csv")


def test_entries_name_size_and_age_and_stay_below_the_prefix(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))
    driver.put("imports/7/uploads/a.csv", b"12345")
    driver.put("imports/8/uploads/b.csv", b"1")

    [entry] = driver.entries("imports/7")

    assert (entry.key, entry.size) == ("imports/7/uploads/a.csv", 5)
    assert entry.modified_at > 0
    assert list(driver.entries("imports/9")) == []


def test_a_write_whose_process_was_killed_is_dropped_once_it_is_old(tmp_path) -> None:
    driver = FileDriver(str(tmp_path / "store"))
    driver.put("imports/7/a.csv", b"whole")
    here = tmp_path / "store" / "imports" / "7"

    def killed():
        yield b"half"
        # What SIGKILL leaves: the temp file, and nothing that removes it.
        [left] = here.glob(".tmp-*")
        os.link(left, here / ".tmp-1-old")
        os.link(left, here / ".tmp-1-new")

    driver.put_chunks("imports/7/b.csv", killed())
    (here / ".tmp-1-new").unlink()
    (here / ".tmp-1-new").write_bytes(b"still being written")
    for name in (".tmp-1-old", "a.csv"):
        os.utime(here / name, (1_000, 1_000))

    assert driver.drop_cut_short("imports", before=2_000) == 1

    assert sorted(path.name for path in here.iterdir()) == [
        ".tmp-1-new",
        "a.csv",
        "b.csv",
    ]
    assert driver.drop_cut_short("nothing-here", before=2_000) == 0
