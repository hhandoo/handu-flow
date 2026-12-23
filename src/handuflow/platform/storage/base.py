"""Abstract storage contract for handu-flow providers.

Defines ``StorageProvider``, the interface implemented by every storage
backend such as local filesystem, object stores, and lakehouse paths.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterable
from typing import Any

from .path import StoragePath

StoragePathList = list[StoragePath]


class StorageProvider(ABC):
    """
    Abstract base class for all storage providers.

    Every storage backend (Local, S3, ADLS, GCS, DBFS, etc.) must
    implement this interface. The rest of handu-flow interacts only
    with this contract and never with a concrete implementation.
    """

    @property
    @abstractmethod
    def name(self) -> str:
        """Return the human-readable name of the storage provider."""

    @abstractmethod
    def exists(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> bool:
        """Return ``True`` if the path exists."""

    @abstractmethod
    def is_file(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> bool:
        """Return ``True`` if the path represents a file."""

    @abstractmethod
    def is_directory(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> bool:
        """Return ``True`` if the path represents a directory."""

    @abstractmethod
    def create_directory(self, path: StoragePath, **kwargs: Any) -> None:
        """Create a directory."""

    @abstractmethod
    def delete(self, path: StoragePath, **kwargs: Any) -> None:
        """Delete a file or directory."""

    @abstractmethod
    def move(
        self,
        source: StoragePath,
        destination: StoragePath,
        **kwargs: Any,
    ) -> None:
        """Move or rename a file or directory."""

    @abstractmethod
    def copy(
        self,
        source: StoragePath,
        destination: StoragePath,
        **kwargs: Any,
    ) -> None:
        """Copy a file or directory."""

    @abstractmethod
    def list(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> Iterable[StoragePath]:
        """Return the contents of a directory."""

    @abstractmethod
    def read_all_files_by_extension_recursively(
        self,
        path: StoragePath,
        extension: str,
        **kwargs: Any,
    ) -> StoragePathList:
        """Return all files matching ``extension`` under ``path``, recursively."""

    @abstractmethod
    def read(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> bytes:
        """Read and return the contents of a file."""

    @abstractmethod
    def create_temp_path(
        self,
        path: StoragePath,
    ) -> StoragePath:
        """Return a temporary path for writing."""

    def is_symlink(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> bool:
        """Return ``True`` if ``path`` is a symbolic link.

        Providers without links (object stores) keep this default, ``False``.
        """
        return False

    def size(
        self,
        path: StoragePath,
        **kwargs: Any,
    ) -> int:
        """Return the size of the file at ``path`` in bytes.

        The default reads the file; providers should override it with a metadata call.
        """
        return len(self.read(path, **kwargs))

    def append(
        self,
        path: StoragePath,
        data: bytes,
        **kwargs: Any,
    ) -> None:
        """Append ``data`` to the file at ``path``, creating it if it is missing.

        A missing file is created through ``write_safe``. The default then appends by
        reading the file and rewriting it through ``write_safe``, which works on every
        provider but costs a full rewrite per call; providers that can append in place
        (the local filesystem) override it.
        """
        if not (self.exists(path) and self.is_file(path)):
            self.write_safe(path, data, **kwargs)
            return
        self.write_safe(path, self.read(path) + data, **kwargs)

    def write_safe(
        self,
        path: StoragePath,
        data: bytes,
        **kwargs: Any,
    ) -> None:
        temp_path = self.create_temp_path(path)

        try:
            self._write(temp_path, data, **kwargs)
            self.move(temp_path, path)
        except Exception:
            self.delete(temp_path)
            raise

    @abstractmethod
    def _write(
        self,
        path: StoragePath,
        data: bytes,
        **kwargs: Any,
    ) -> None:
        """Write directly to the given path."""
