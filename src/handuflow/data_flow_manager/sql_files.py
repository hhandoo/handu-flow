"""The SQL file of a custom_selection: where it is, and its text."""

from __future__ import annotations

import os
import re
from typing import TYPE_CHECKING

from ..platform.storage import StoragePath
from ..platform.storage.providers.local import LocalStorageProvider

if TYPE_CHECKING:
    from ..platform.configurator import ConfigurationContext

# A URI such as s3://bucket/x.sql or dbfs:/x.sql (two letters at least, so a
# Windows drive letter is not taken for a scheme).
_URI_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]+:")


def sql_file_path(context: ConfigurationContext, sql_file: str) -> StoragePath:
    """Resolve a custom selection SQL file against the handu-flow directory.

    An absolute path or a URI (``s3://...``, ``dbfs:/...``) is used as-is; a relative path is
    relative to the context's storage_path.
    """

    if os.path.isabs(sql_file) or _URI_SCHEME.match(sql_file):
        return StoragePath(sql_file)

    base = getattr(context, "storage_path", None)
    if base is None:
        return StoragePath(sql_file)
    return StoragePath(f"{str(base).rstrip('/')}/{sql_file}")


def read_sql_file(context: ConfigurationContext, path: StoragePath) -> str:
    """Read a SQL file through the configured storage provider."""

    storage_manager = getattr(context, "storage_manager", None)
    provider = storage_manager.provider if storage_manager is not None else LocalStorageProvider()
    return provider.read(path).decode("utf-8")
