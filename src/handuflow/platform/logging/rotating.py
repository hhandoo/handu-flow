"""Rotating file logging handler backed by the handu-flow storage layer."""

from __future__ import annotations

import contextlib
import logging
import threading

from handuflow.platform.exceptions.domains.configuration import ConfigurationError
from handuflow.platform.exceptions.domains.storage import StorageError
from handuflow.platform.storage.base import StorageProvider
from handuflow.platform.storage.path import StoragePath

from ._paths import parent_of

_EMIT_ERRORS = (
    AttributeError,
    KeyError,
    OSError,
    RecursionError,
    RuntimeError,
    TypeError,
    UnicodeError,
    ValueError,
    ConfigurationError,
    StorageError,
)


class StorageRotatingFileHandler(logging.Handler):
    """
    Write log records to storage and rotate when the file exceeds ``max_bytes``.

    Rotation follows the standard pattern:
    ``app.log`` -> ``app.log.1`` -> ``app.log.2``, and so on.

    Each record is appended to the file (``StorageProvider.append``); the file is never
    re-read or rewritten per record. A lock is used because loggers may be called from
    multiple threads and the size check, rotation and append of one record must not
    interleave with another thread's.
    """

    def __init__(
        self,
        path: StoragePath,
        storage: StorageProvider,
        max_bytes: int,
        backup_count: int,
        encoding: str = "utf-8",
    ) -> None:
        super().__init__()
        self.path = path
        self._storage = storage
        self.max_bytes = max_bytes
        self.backup_count = backup_count
        self.encoding = encoding
        self._lock = threading.Lock()

    def emit(self, record: logging.LogRecord) -> None:
        try:
            message = self.format(record) + "\n"
            with self._lock:
                self._append(message.encode(self.encoding))
        except _EMIT_ERRORS:
            self.handleError(record)

    def _append(self, data: bytes) -> None:
        self._ensure_parent_exists()

        current_size = self._read_current()
        if current_size and 0 < self.max_bytes < current_size + len(data):
            self._rotate()

        # One append per record: the I/O is proportional to the record, not to the file,
        # and a line another process appended meanwhile is kept (no read-modify-write).
        self._storage.append(self.path, data)

    def _read_current(self) -> int:
        """Return the current size of the log file in bytes (0 if it does not exist yet).

        Only the size is read (a metadata call on providers that implement ``size``),
        not the content: it decides whether the next record triggers a rotation.
        """
        if self._storage.exists(self.path) and self._storage.is_file(self.path):
            return self._storage.size(self.path)
        return 0

    def _ensure_parent_exists(self) -> None:
        parent = parent_of(self.path)
        if not self._storage.exists(parent):
            # Another run of the project may create the folder at the same moment.
            with contextlib.suppress(FileExistsError):
                self._storage.create_directory(parent, parents=True)

    def _backup_path(self, index: int) -> StoragePath:
        return StoragePath(f"{self.path.uri}.{index}")

    def _rotate(self) -> None:
        if self.backup_count <= 0:
            if self._storage.exists(self.path):
                self._storage.delete(self.path)
            return

        oldest = self._backup_path(self.backup_count)
        if self._storage.exists(oldest):
            self._storage.delete(oldest)

        for index in range(self.backup_count - 1, 0, -1):
            source = self._backup_path(index)
            destination = self._backup_path(index + 1)
            if self._storage.exists(source):
                self._storage.move(source, destination)

        if self._storage.exists(self.path):
            self._storage.move(self.path, self._backup_path(1))
