"""A StorageProvider test double for C12: a non-local URI scheme over a real folder.

``RemappingProvider`` serves URIs such as ``hfqa-store://<tag>/project/config.ini`` from
a real directory, the way an object-store provider (s3://, abfss://) would serve them:
every operation goes through the provider, and the URIs are not local paths, so the
builtin ``open()`` cannot read them. It records every read, so a test can see which
component read which file through the provider.
"""

from __future__ import annotations

import shutil
import uuid
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from handuflow.platform.storage import StoragePath, StorageProvider


class RemappingProvider(StorageProvider):
    def __init__(self, scheme_root: str, real_root: Path) -> None:
        self.scheme_root = scheme_root.rstrip("/")
        self.real_root = real_root
        self.reads: list[str] = []

    # mapping ----------------------------------------------------------------------
    def real(self, path: StoragePath) -> Path:
        uri = path.uri
        if not uri.startswith(self.scheme_root):
            raise FileNotFoundError(f"not served by this provider: {uri}")
        relative = uri[len(self.scheme_root) :].lstrip("/")
        return self.real_root / relative

    def virtual(self, real: Path) -> StoragePath:
        relative = real.relative_to(self.real_root).as_posix()
        return StoragePath(f"{self.scheme_root}/{relative}")

    # StorageProvider ----------------------------------------------------------------
    @property
    def name(self) -> str:
        return "qa-remapping"

    def exists(self, path: StoragePath, **kwargs: Any) -> bool:
        return self.real(path).exists()

    def is_file(self, path: StoragePath, **kwargs: Any) -> bool:
        return self.real(path).is_file()

    def is_directory(self, path: StoragePath, **kwargs: Any) -> bool:
        return self.real(path).is_dir()

    def create_directory(self, path: StoragePath, **kwargs: Any) -> None:
        self.real(path).mkdir(**kwargs)

    def delete(self, path: StoragePath, **kwargs: Any) -> None:
        target = self.real(path)
        if target.is_dir():
            shutil.rmtree(target)
        elif target.exists():
            target.unlink()

    def move(self, source: StoragePath, destination: StoragePath, **kwargs: Any) -> None:
        dst = self.real(destination)
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(self.real(source)), str(dst))

    def copy(self, source: StoragePath, destination: StoragePath, **kwargs: Any) -> None:
        src, dst = self.real(source), self.real(destination)
        if src.is_dir():
            shutil.copytree(src, dst)
        else:
            shutil.copy2(src, dst)

    def list(self, path: StoragePath, **kwargs: Any) -> Iterable[StoragePath]:
        for child in sorted(self.real(path).iterdir()):
            yield self.virtual(child)

    def read_all_files_by_extension_recursively(
        self, path: StoragePath, extension: str, **kwargs: Any
    ) -> list[StoragePath]:
        root = self.real(path)
        if not root.is_dir():
            return []
        suffix = extension.lower() if extension.startswith(".") else f".{extension.lower()}"
        return [
            self.virtual(p)
            for p in sorted(root.rglob("*"))
            if p.is_file() and p.suffix.lower() == suffix
        ]

    def read(self, path: StoragePath, **kwargs: Any) -> bytes:
        self.reads.append(path.uri)
        return self.real(path).read_bytes()

    def create_temp_path(self, path: StoragePath) -> StoragePath:
        return StoragePath(f"{self.scheme_root}/tmp/{uuid.uuid4().hex}")

    def _write(self, path: StoragePath, data: bytes, **kwargs: Any) -> None:
        target = self.real(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
