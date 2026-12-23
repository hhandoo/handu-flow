"""Local filesystem storage adapter for handu-flow."""

from __future__ import annotations

import shutil
import tempfile
import uuid
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from ..base import StoragePathList, StorageProvider
from ..path import StoragePath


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
        p = Path(path.uri)

        if p.is_dir():
            shutil.rmtree(p)
        elif p.exists():
            p.unlink()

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
        temp_dir = Path(tempfile.gettempdir()) / "handuflow"
        temp_dir.mkdir(parents=True, exist_ok=True)

        temp_file = temp_dir / uuid.uuid4().hex

        return StoragePath(str(temp_file))

    def _write(
        self,
        path: StoragePath,
        data: bytes,
        **kwargs: Any,
    ) -> None:
        p = Path(path.uri)

        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
