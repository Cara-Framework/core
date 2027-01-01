"""
File-based Storage Driver for the Cara framework.

This module implements a storage driver that saves and retrieves binary data as files in a specified
directory.
"""

from __future__ import annotations

import contextlib
import fcntl
import os
import shutil
import stat
import uuid
from collections.abc import Iterable, Iterator
from pathlib import Path, PurePosixPath
from typing import BinaryIO

from cara.exceptions import (
    KeyNotFoundException,
    StorageConfigurationException,
    StorageException,
)
from cara.storage.contracts import StorageContract, StoredEntry


class FileDriver(StorageContract):
    """
    File-based Storage Driver for the Cara framework.

    This module implements a storage driver that saves and retrieves binary data as files in a
    specified directory.

    The base directory is injected via constructor (from StorageProvider).
    """

    driver_name = "file"

    #: A sibling being written, before it takes its key's name.
    _TMP_PREFIX = ".tmp-"

    def __init__(self, base_directory: str):
        if not base_directory or not isinstance(base_directory, str):
            raise StorageConfigurationException(
                "'storage.drivers.file.path' must be a non-empty string."
            )

        self.base_dir = os.path.abspath(base_directory)
        try:
            os.makedirs(self.base_dir, exist_ok=True)
        except Exception as e:
            raise StorageConfigurationException(
                f"Cannot create storage directory '{self.base_dir}': {e}"
            ) from e

    def put(self, key: str, data: bytes) -> None:
        """Store ``data`` under ``key``; the key holds the old bytes or the
        new ones, never a mix.

        Written to a sibling temp file and renamed over the key. Opening the
        key itself with ``"wb"`` truncated it first: a reader during an
        overwrite got an empty or half-written object (a scrubbed photo read
        back mid-rewrite and cached upstream), and a write that failed
        left the key empty instead of unchanged.
        """
        self.put_chunks(key, (data,))

    def put_chunks(self, key: str, chunks: Iterable[bytes]) -> None:
        """``put`` for bytes that arrive in pieces, never held together. An
        error ``chunks`` raises itself is the caller's: it propagates as it is,
        with the key unchanged."""
        file_path = self._file_path(key)
        directory = os.path.dirname(file_path)
        tmp_path = os.path.join(
            directory, f"{self._TMP_PREFIX}{os.getpid()}-{uuid.uuid4().hex}"
        )
        source_error: Exception | None = None
        try:
            fd = self._create_in(directory, tmp_path)
            with os.fdopen(fd, "wb") as f:
                pieces = iter(chunks)
                while True:
                    try:
                        piece = next(pieces, None)
                    except Exception as e:
                        source_error = e
                        raise
                    if piece is None:
                        break
                    f.write(piece)
            # An overwrite keeps the permissions the key already had.
            with contextlib.suppress(OSError):
                os.chmod(tmp_path, stat.S_IMODE(os.stat(file_path).st_mode))
            os.replace(tmp_path, file_path)
        except Exception as e:
            with contextlib.suppress(OSError):
                os.remove(tmp_path)
            if source_error is not None:
                raise
            raise StorageException(f"Failed to write data for key '{key}': {e}") from e

    def append(self, key: str, data: bytes, *, offset: int, create: bool = False) -> int:
        """Write ``data`` at ``offset``; the object's size afterwards. The object
        has to be there, unless ``create`` opens it with its first part.

        One writer at a time (``flock``), and the size is read under the lock,
        so a part sent twice, or by two requests at once, lands once. A write
        cut short is finished by the same part sent again: it starts at the
        same ``offset``, over whatever landed.
        """
        if offset < 0:
            raise StorageException("An append offset must not be negative.")
        file_path = self._file_path(key)
        create = create and offset == 0
        flags = os.O_RDWR | (os.O_CREAT if create else 0)
        try:
            if create:
                os.makedirs(os.path.dirname(file_path), exist_ok=True)
            with os.fdopen(os.open(file_path, flags, 0o666), "r+b") as f:
                fcntl.flock(f, fcntl.LOCK_EX)
                size = os.fstat(f.fileno()).st_size
                if size < offset or size >= offset + len(data):
                    return size
                f.seek(offset)
                f.write(data)
                f.flush()
                return os.fstat(f.fileno()).st_size
        except self._ABSENT as e:
            raise KeyNotFoundException(f"Key '{key}' not found in storage.") from e
        except Exception as e:
            raise StorageException(f"Failed to append to key '{key}': {e}") from e

    def move(self, source: str, target: str) -> None:
        """Rename one object over another key, in one step."""
        source_path, target_path = self._file_path(source), self._file_path(target)
        try:
            os.makedirs(os.path.dirname(target_path), exist_ok=True)
            os.replace(source_path, target_path)
        except self._ABSENT as e:
            raise KeyNotFoundException(f"Key '{source}' not found in storage.") from e
        except Exception as e:
            raise StorageException(f"Failed to move key '{source}': {e}") from e
        self._prune_empty_parents(os.path.dirname(source_path))

    def entries(self, prefix: str) -> Iterator[StoredEntry]:
        """Every object below ``prefix``, unordered. A write in progress is not
        an object yet, and one deleted during the walk is left out."""
        return self._files(prefix, being_written=False)

    def drop_cut_short(self, prefix: str, before: float) -> int:
        """Delete the temp files ``put_chunks`` left below ``prefix`` when its
        process was killed: no code of that process ran to remove them, and
        :meth:`entries` never names them."""
        left = [
            entry.key
            for entry in self._files(prefix, being_written=True)
            if entry.modified_at < before
        ]
        return sum(1 for key in left if self.delete(key))

    def _files(self, prefix: str, *, being_written: bool) -> Iterator[StoredEntry]:
        """The objects below ``prefix``, or the writes that are none yet."""
        root = Path(self.base_dir).resolve()
        for directory, _names, files in os.walk(self._file_path(prefix)):
            for name in files:
                if name.startswith(self._TMP_PREFIX) is not being_written:
                    continue
                path = Path(directory, name)
                try:
                    found = path.stat()
                except self._ABSENT:
                    continue
                yield StoredEntry(
                    path.relative_to(root).as_posix(), found.st_size, found.st_mtime
                )

    @staticmethod
    def _create_in(directory: str, path: str) -> int:
        """Create ``path`` (new, default permissions) inside ``directory``.

        ``delete`` prunes a directory the moment it is empty, so a delete of
        the last sibling can remove ``directory`` between the ``makedirs`` and
        the create here — an upload racing the worker that discards the
        previous import. Recreate it and try again instead of failing the put.
        """
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        for _ in range(2):
            os.makedirs(directory, exist_ok=True)
            with contextlib.suppress(FileNotFoundError):
                return os.open(path, flags, 0o666)
        os.makedirs(directory, exist_ok=True)
        return os.open(path, flags, 0o666)

    #: What the OS answers for a key that is not there: no such file, or a path
    #: component that is a file rather than a directory.
    _ABSENT = (FileNotFoundError, NotADirectoryError)

    def get(self, key: str) -> bytes:
        """The bytes under ``key``; ``KeyNotFoundException`` when it is absent.

        Opened directly, never probed first: an ``exists`` check before the
        ``open`` left a window where a concurrent delete turned "not found"
        into a read failure (a 5xx for a photo that is simply gone).
        """
        file_path = self._file_path(key)
        try:
            with open(file_path, "rb") as f:
                return f.read()
        except self._ABSENT as e:
            raise KeyNotFoundException(f"Key '{key}' not found in storage.") from e
        except Exception as e:
            raise StorageException(f"Failed to read data for key '{key}': {e}") from e

    def open(self, key: str) -> BinaryIO:
        """The object under ``key`` as an open file; deleted meanwhile, the
        reader still reads it to its end. The caller closes it."""
        file_path = self._file_path(key)
        try:
            return open(file_path, "rb")
        except self._ABSENT as e:
            raise KeyNotFoundException(f"Key '{key}' not found in storage.") from e
        except Exception as e:
            raise StorageException(f"Failed to read data for key '{key}': {e}") from e

    def delete(self, key: str) -> bool:
        """Remove ``key``; ``False`` when it was already gone (also when a
        concurrent delete removed it first)."""
        file_path = self._file_path(key)
        try:
            os.remove(file_path)
        except self._ABSENT:
            return False
        except Exception as e:
            raise StorageException(f"Failed to delete key '{key}': {e}") from e
        self._prune_empty_parents(os.path.dirname(file_path))
        return True

    def exists(self, key: str) -> bool:
        return os.path.exists(self._file_path(key))

    def delete_directory(self, key: str) -> bool:
        """Delete one logical directory without allowing storage-root escape."""
        directory = self._file_path(key)
        if not os.path.exists(directory):
            return False
        if not os.path.isdir(directory):
            raise StorageException(f"Storage key '{key}' is not a directory.")
        try:
            shutil.rmtree(directory)
            self._prune_empty_parents(os.path.dirname(directory))
            return True
        except Exception as e:
            raise StorageException(
                f"Failed to delete storage directory '{key}': {e}"
            ) from e

    def _file_path(self, key: str) -> str:
        """Resolve a logical key to its exact, hierarchy-preserving path."""
        if not isinstance(key, str) or not key.strip() or "\x00" in key:
            raise StorageException("Storage keys must be non-empty strings.")

        normalized = key.replace("\\", "/")
        logical = PurePosixPath(normalized)
        if logical.is_absolute() or any(part in {".", ".."} for part in logical.parts):
            raise StorageException(f"Unsafe storage key '{key}'.")

        candidate = Path(self.base_dir, *logical.parts).resolve()
        root = Path(self.base_dir).resolve()
        try:
            candidate.relative_to(root)
        except ValueError as exc:
            raise StorageException(f"Storage key '{key}' escapes its root.") from exc
        if candidate == root:
            raise StorageException("A storage key cannot address the storage root.")
        return str(candidate)

    def _prune_empty_parents(self, directory: str) -> None:
        root = Path(self.base_dir).resolve()
        current = Path(directory).resolve()
        while current != root:
            try:
                current.relative_to(root)
                current.rmdir()
            except OSError, ValueError:
                return
            current = current.parent
