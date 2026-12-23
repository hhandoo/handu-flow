"""Log-handler measurements for the concurrency QA area (no Spark needed).

``CountingProvider`` is the local storage provider with byte counters, so the I/O a log
handler causes can be measured exactly (bytes written and read per record), instead of
timing it. ``rotating_writer`` is the body of one child process of the cross-process
rotating-log test; it is started with multiprocessing's ``spawn`` context and
synchronised with multiprocessing Events (no sleeps).
"""

from __future__ import annotations

import logging
import threading
from pathlib import Path
from typing import Any

from handuflow.platform.logging import StorageRotatingFileHandler
from handuflow.platform.storage.path import StoragePath
from handuflow.platform.storage.providers.local import LocalStorageProvider


class CountingProvider(LocalStorageProvider):
    """LocalStorageProvider that counts the bytes it writes and reads."""

    def __init__(self) -> None:
        super().__init__()
        self._lock = threading.Lock()
        self.written = 0
        self.read_bytes = 0
        self.writes = 0

    def reset(self) -> None:
        with self._lock:
            self.written = self.read_bytes = self.writes = 0

    def _write(self, path: StoragePath, data: bytes, **kwargs: Any) -> None:
        with self._lock:
            self.written += len(data)
            self.writes += 1
        super()._write(path, data, **kwargs)

    def read(self, path: StoragePath, **kwargs: Any) -> bytes:
        data = super().read(path, **kwargs)
        with self._lock:
            self.read_bytes += len(data)
        return data


def record(message: str, name: str = "HFQAlogcost") -> logging.LogRecord:
    return logging.LogRecord(name, logging.INFO, __file__, 0, message, None, None)


def rotating_writer(path: str, role: str, read_done: Any, other_written: Any) -> None:
    """One process writing one line to the shared rotating log of a project.

    role "slow": its emit reads the current file, then waits until the other process
    has written its own line, then writes (current content + its line).
    role "fast": waits until the slow process has read the file, writes its line.
    """

    handler = StorageRotatingFileHandler(StoragePath(path), LocalStorageProvider(), 0, 1)
    handler.setFormatter(logging.Formatter("%(message)s"))
    if role == "slow":
        original = handler._read_current

        def read_then_wait() -> bytes:
            data = original()
            read_done.set()
            if not other_written.wait(60):
                raise TimeoutError("the fast writer never wrote")
            return data

        handler._read_current = read_then_wait  # type: ignore[method-assign]
        handler.emit(record("line from process slow"))
    else:
        if not read_done.wait(60):
            raise TimeoutError("the slow writer never read")
        handler.emit(record("line from process fast"))
        other_written.set()
    handler.close()


def read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8") if path.exists() else ""
