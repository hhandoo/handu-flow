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


def _segments(value: str) -> list[str]:
    return value.replace("\\", "/").split("/")


def log_directory_name_problem(value: str) -> str | None:
    """Return why ``value`` is not a folder under the project directory, or ``None``.

    Accepted: a relative path such as ``logs`` or ``logs/app``. Rejected: an absolute path
    (``/x``, ``\\x``, ``C:...``), a URI (``scheme://...``), a NUL character and any ``..``
    segment, so the log directory (and the retention purge that walks it) can never leave
    the project directory. A blank value is left to the ``log_directory_name is mandatory``
    validation rule and returns ``None`` here.
    """
    text = value.strip()
    if not text:
        return None
    if "\x00" in text:
        return "it contains a NUL character"
    if "://" in text:
        return "it is a URI, not a folder under the project directory"
    if text[0] in "/\\" or (len(text) > 1 and text[1] == ":"):
        return "it is an absolute path"
    if ".." in _segments(text):
        return "it contains a '..' segment"
    return None


def log_file_name_problem(value: str) -> str | None:
    """Return why ``value`` is not a plain file name, or ``None``.

    The name is used as ``<log_file_name>_<run_id>.log`` (standard) or
    ``<log_file_name>.log`` (rotating) inside the log folder, so it must not contain a
    path separator (``/`` or ``\\``), a drive prefix (``C:``) or a NUL character. A blank
    value is left to the ``log_file_name is mandatory`` validation rule and returns
    ``None`` here.
    """
    text = value.strip()
    if not text:
        return None
    if "\x00" in text:
        return "it contains a NUL character"
    if "/" in text or "\\" in text:
        return "it contains a path separator"
    if len(text) > 1 and text[1] == ":":
        return "it starts with a drive prefix"
    return None
