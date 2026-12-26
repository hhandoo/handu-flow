"""Local filesystem storage adapter for handu-flow."""

from __future__ import annotations

import atexit
import contextlib
import os
import shutil
import stat
import tempfile
import threading
import uuid
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from ...exceptions.domains.storage import StorageError
from ...exceptions.errors.storage import StorageErrors
from ..base import StoragePathList, StorageProvider
from ..path import StoragePath

_TEMP_DIRECTORY_PREFIX = "handuflow-"
_temp_directories: dict[str, Path] = {}
_temp_directories_lock = threading.Lock()


def _check_private_directory(directory: Path) -> None:
    """Raise ``StorageError`` unless ``directory`` is a private directory of this user.

    Private means: a real directory (not a symbolic link), owned by the current user, with
    no permission for group or others. Ownership and mode are only checked where the
    platform has them (POSIX).
    """
    try:
        info = directory.lstat()
    except OSError as exc:
        raise StorageError(
            StorageErrors.UNSAFE_TEMP_DIRECTORY, path=str(directory), cause=exc
        ) from exc

    if not stat.S_ISDIR(info.st_mode):
        raise StorageError(
            StorageErrors.UNSAFE_TEMP_DIRECTORY,
            path=str(directory),
            reason="not a directory (or a symbolic link)",
        )
    getuid = getattr(os, "getuid", None)
    if getuid is None:
        return
    if info.st_uid != getuid():
        raise StorageError(
            StorageErrors.UNSAFE_TEMP_DIRECTORY,
            path=str(directory),
            reason=f"owned by uid {info.st_uid}, not by uid {getuid()}",
        )
    if info.st_mode & 0o077:
        raise StorageError(
            StorageErrors.UNSAFE_TEMP_DIRECTORY,
            path=str(directory),
            reason=f"mode {oct(stat.S_IMODE(info.st_mode))} is open to group or others",
        )


def _remove_if_empty(directory: Path) -> None:
    # Best-effort cleanup at interpreter exit: a directory that still holds files (or was
    # already removed) is left as it is; there is nobody left to report an error to.
    with contextlib.suppress(OSError):
        directory.rmdir()


def _ignore_missing(_function: object, _path: str, error: BaseException) -> None:
    """For ``shutil.rmtree``: go on when another process deleted an entry first.

    Python 3.13 does this by itself; Python 3.12 stops and leaves the rest of the folder.
    """
    if not isinstance(error, FileNotFoundError):
        raise error


def _private_temp_directory() -> Path:
    """Return this process's private temporary directory, creating it on first use.

    The directory is made by ``tempfile.mkdtemp`` in the system temp directory: an
    unpredictable name, created atomically with mode 0700 by the current user, so no other
    user can own, pre-create or read it (unlike the fixed ``<tmp>/handuflow`` used before).
    It is checked again on every use and re-created if it was removed; a directory that is
    no longer private raises ``StorageError`` (``UNSAFE_TEMP_DIRECTORY``) instead of
    writing data where another user could read or replace it.
    """
    root = tempfile.gettempdir()
    with _temp_directories_lock:
        directory = _temp_directories.get(root)
        if directory is None or not os.path.lexists(directory):
            try:
                directory = Path(tempfile.mkdtemp(prefix=_TEMP_DIRECTORY_PREFIX, dir=root))
            except OSError as exc:
                raise StorageError(
                    StorageErrors.UNSAFE_TEMP_DIRECTORY, path=root, cause=exc
                ) from exc
            _temp_directories[root] = directory
            atexit.register(_remove_if_empty, directory)
    _check_private_directory(directory)
    return directory


class LocalStorageProvider(StorageProvider):
    @property
    def name(self) -> str:
        return "local"

    def exists(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> bool:
        return Path(path.uri).exists()

    def is_file(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> bool:
        return Path(path.uri).is_file()

    def is_directory(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> bool:
        return Path(path.uri).is_dir()

    def is_symlink(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> bool:
        return Path(path.uri).is_symlink()

    def size(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> int:
        return Path(path.uri).stat().st_size

    def append(
        self,
        path: StoragePath,
        data: bytes,
        **kwargs: Any,
    ) -> None:
        """Append ``data`` in place (``O_APPEND``): one write of ``data``, no rewrite.

        A missing file (and its parent folders) is created through ``write_safe``, so it
        appears whole with its first content.
        """
        p = Path(path.uri)
        if not p.is_file():
            p.parent.mkdir(parents=True, exist_ok=True)
            self.write_safe(path, data, **kwargs)
            return
        self._write(path, data, append=True)

    def create_directory(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> None:
        Path(path.uri).mkdir(**kwargs)

    def delete(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> None:
        """Delete a file, a link or a folder with its contents; nothing happens if it is gone.

        That includes a path another process deletes at the same time: two runs of one
        project purge the same expired log folders.
        """
        p = Path(path.uri)

        try:
            if p.is_symlink():
                # Remove the link itself, never the tree it points to.
                p.unlink()
            elif p.is_dir():
                shutil.rmtree(p, onexc=_ignore_missing)
            elif p.exists():
                p.unlink()
        except FileNotFoundError:
            if p.exists() or p.is_symlink():
                raise

    def move(
        self,
        source: StoragePath,
        destination: StoragePath,
        **kwargs: Any,
    ) -> None:
        shutil.move(source.uri, destination.uri)

    def copy(
        self,
        source: StoragePath,
        destination: StoragePath,
        **kwargs: Any,
    ) -> None:
        src = Path(source.uri)
        dst = Path(destination.uri)

        if src.is_dir():
            shutil.copytree(src, dst, **kwargs)
        else:
            shutil.copy2(src, dst)

    def list(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> Iterable[StoragePath]:
        for child in Path(path.uri).iterdir():
            yield StoragePath(str(child))

    def read_all_files_by_extension_recursively(
        self,
        path: StoragePath,
        extension: str,
        **kwargs: Any,
    ) -> StoragePathList:
        normalized_extension = extension.lower()
        if not normalized_extension.startswith("."):
            normalized_extension = f".{normalized_extension}"

        root = Path(path.uri)
        if not root.is_dir():
            return []

        # Symlinked folders are followed (Path.is_dir follows links), like every
        # other directory walk in handu-flow, so the feeds validation checks are
        # the feeds the run loads. A folder already visited (a symlink loop or two
        # links to one folder) is walked once.
        found: list[StoragePath] = []
        visited: set[tuple[int, int]] = set()
        pending = [root]

        while pending:
            directory = pending.pop()
            status = directory.stat()
            key = (status.st_dev, status.st_ino)
            if key in visited:
                continue
            visited.add(key)

            for child in sorted(directory.iterdir(), reverse=True):
                if child.is_dir():
                    pending.append(child)
                elif child.name.lower().endswith(normalized_extension):
                    # Not only regular files: a dangling link named like a feed is
                    # listed, so reading it fails loudly instead of the feed being
                    # skipped.
                    found.append(StoragePath(str(child)))

        return found

    def read(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> bytes:
        return Path(path.uri).read_bytes()

    def create_temp_path(
        self,
        path: StoragePath,
    ) -> StoragePath:
        temp_file = _private_temp_directory() / uuid.uuid4().hex

        return StoragePath(str(temp_file))

    def _write(
        self,
        path: StoragePath,
        data: bytes,
        **kwargs: Any,
    ) -> None:
        """Write ``data`` to ``path``; with ``append=True`` add it at the end of the file."""
        p = Path(path.uri)

        p.parent.mkdir(parents=True, exist_ok=True)
        if kwargs.get("append"):
            # Unbuffered O_APPEND: every write lands at the current end of the file, even
            # when another process appends to the same file.
            with p.open("ab", buffering=0) as handle:
                view = memoryview(data)
                while view:
                    written = handle.write(view)
                    if not written:
                        raise OSError(f"no progress appending to {p}")
                    view = view[written:]
            return
        p.write_bytes(data)
