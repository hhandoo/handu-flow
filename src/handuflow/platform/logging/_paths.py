"""Path helpers shared by the storage-backed log handlers."""

from __future__ import annotations

from pathlib import Path

from handuflow.platform.storage.path import StoragePath


def parent_of(path: StoragePath) -> StoragePath:
    """Return the parent location of ``path`` without mangling URI schemes.

    ``pathlib`` collapses the ``//`` of URIs such as ``abfss://c@a.dfs.core.windows.net/x``,
    so URIs are split on their last ``/`` instead. Plain local paths still use ``pathlib``.
    """
    uri = path.uri
    if "://" not in uri:
        return StoragePath(str(Path(uri).parent))

    scheme, _, rest = uri.partition("://")
    head, separator, _ = rest.rstrip("/").rpartition("/")
    if not separator:
        return StoragePath(f"{scheme}://{rest}")
    return StoragePath(f"{scheme}://{head}")
