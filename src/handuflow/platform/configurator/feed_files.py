"""The feed files of one run: listed once, each read once.

Validation, the data quality manager and the load manager all work from the
same list and the same bytes, so a run loads exactly the feed definitions it
validated, even when files under feed_configuration/ change during the run.
"""

from __future__ import annotations

import threading

from ..storage import StoragePath
from ..storage.base import StorageProvider

FEED_CONFIGURATION_DIR = "feed_configuration"
FEED_FILE_EXTENSION = ".yml"


def discover_feed_files(
    provider: StorageProvider,
    root: StoragePath,
) -> tuple[StoragePath, ...]:
    """Return every feed file (``*.yml``, any letter case) under ``root/feed_configuration``.

    Every sub-folder is searched, whatever its name; symlinked folders are
    followed. The result is sorted by path so runs are reproducible.
    """

    feed_configuration = StoragePath(f"{root.uri.rstrip('/')}/{FEED_CONFIGURATION_DIR}")
    files = provider.read_all_files_by_extension_recursively(
        feed_configuration,
        FEED_FILE_EXTENSION,
    )
    unique = {file_path.uri: file_path for file_path in files}
    return tuple(unique[uri] for uri in sorted(unique))


class FeedFileContents:
    """The bytes of each feed file, read from storage the first time they are asked for.

    Later reads of the same file return the same bytes, so a file edited after
    validation read it is never loaded in its unvalidated form.
    """

    __slots__ = ("_contents", "_lock")

    def __init__(self) -> None:
        self._contents: dict[str, bytes] = {}
        self._lock = threading.Lock()

    def read(self, provider: StorageProvider, path: StoragePath) -> bytes:
        """Return the bytes of ``path``; read errors propagate and nothing is cached."""

        with self._lock:
            content = self._contents.get(path.uri)
            if content is None:
                content = provider.read(path)
                self._contents[path.uri] = content
            return content
