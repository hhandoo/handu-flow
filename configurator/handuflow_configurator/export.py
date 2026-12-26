"""Export the configuration of a project as one zip file."""

from __future__ import annotations

import configparser
import contextlib
import os
import re
import time
import uuid
import zipfile
from dataclasses import dataclass
from pathlib import Path

from .engine import CONFIG_FILE, closed_link, is_inside
from .project import Project, ProjectError

MAX_EXPORT_BYTES = 100 * 1024 * 1024
# What runs of handu-flow leave in a project, also under an earlier folder name.
_RUN_FILE = re.compile(r"(^|/)\d{4}-\d{2}-\d{2}/[^/]+/load_report\.(html|json)$|\.log(\.\d+)?$")
# Runs never write these, so they are configuration even in a log or report folder.
_OFF = ("false", "no", "off", "0")
_CONFIGURATION = (".yml", ".yaml", ".sql", ".ini")


@dataclass(frozen=True)
class Exported:
    path: Path
    files: list[str]
    skipped_links: list[str]


def _run_folders(config: bytes) -> set[str]:
    """The log and report folders, relative to the project, as config.ini names them.

    In small letters and with single slashes, as ``configuration_files`` compares them.
    """

    parser = configparser.ConfigParser(interpolation=None)
    # Without a usable config.ini the default names count.
    with contextlib.suppress(configparser.Error, UnicodeDecodeError):
        parser.read_string(config.decode("utf-8-sig"))
    names = [parser.get("LOGGING", "log_directory_name", fallback="logs")]
    if parser.get("OUTBOUND", "enabled", fallback="true").strip().lower() not in _OFF:
        names.append(parser.get("OUTBOUND", "directory_name", fallback="outbound"))
    parts = ([p for p in name.strip().replace("\\", "/").split("/") if p not in ("", ".")]
             for name in names)  # fmt: skip
    return {"/".join(found).lower() for found in parts if found}


def configuration_files(project: Project) -> tuple[dict[str, Path], list[str]]:
    """The files that belong to the configuration, and the links that were not followed.

    Everything in the folder except what runs write (logs and load reports) and hidden
    files such as ``.git`` and ``.env``: feeds may name SQL files anywhere in the project.
    """

    config = project.read(CONFIG_FILE)
    if config is None:
        raise ProjectError(f"{project.root} has no config.ini.")
    left_out = _run_folders(config)
    files: dict[str, Path] = {}
    skipped: list[str] = []

    def walk(folder: Path, prefix: str, above: tuple[Path, ...], of_runs: bool) -> None:
        real = folder.resolve()
        if real in above:  # a link to a folder it is in
            skipped.append(prefix.rstrip("/"))
            return
        with os.scandir(folder) as entries:
            found = sorted(entries, key=lambda entry: entry.name)
        for entry in found:
            name, path = prefix + entry.name, Path(entry.path)
            if entry.name.startswith(".") or _RUN_FILE.search(name):
                continue
            if closed_link(entry) or not is_inside(project.root, path):
                skipped.append(name)
            elif path.is_dir():
                walk(path, f"{name}/", (*above, real), of_runs or name.lower() in left_out)
            elif path.is_file():
                if not of_runs or name.lower().endswith(_CONFIGURATION):
                    files[name] = path
            elif entry.is_symlink():
                skipped.append(name)

    try:
        walk(project.root, "", (), False)
    except OSError as exc:
        raise ProjectError(f"The folder cannot be read: {exc.strerror or exc}") from exc
    return files, skipped


def export_zip(project: Project, target: Path) -> Exported:
    """Write the saved configuration to ``target`` in one step: a whole zip or none.

    The zip holds one folder with the name of the project, so it unpacks to a usable copy.
    """

    if is_inside(project.root, target.parent):
        raise ProjectError(
            "Save the zip outside the project folder: handu-flow accepts no other files there."
        )
    files, skipped = configuration_files(project)
    top = project.root.name or "handuflow_dir"
    temporary = target.parent / f"handuflow_export_{uuid.uuid4().hex}.tmp"
    contents: dict[str, bytes] = {}
    total = 0
    try:
        for name, path in files.items():
            total += path.stat().st_size
            if total > MAX_EXPORT_BYTES:
                raise ProjectError(
                    "The folder holds more than 100 MB besides logs and reports, so it is not "
                    "exported. Is there data in the project folder?"
                )
            contents[f"{top}/{name}"] = path.read_bytes()
        with zipfile.ZipFile(temporary, "x", zipfile.ZIP_DEFLATED) as archive:
            for name, data in contents.items():
                # A zip cannot hold a time before 1980 or after 2107.
                changed = time.localtime(files[name[len(top) + 1 :]].stat().st_mtime)[:6]
                entry = zipfile.ZipInfo(
                    name, min(max(changed, (1980, 1, 1, 0, 0, 0)), (2107, 12, 31, 23, 59, 58))
                )
                entry.external_attr = 0o100644 << 16
                archive.writestr(entry, data, zipfile.ZIP_DEFLATED)
        with zipfile.ZipFile(temporary) as archive:
            if {name: archive.read(name) for name in archive.namelist()} != contents:
                raise ProjectError("The zip did not hold what was written to it. Try again.")
        os.replace(temporary, target)
    except (OSError, zipfile.BadZipFile, UnicodeError) as exc:
        reason = getattr(exc, "strerror", None) or exc
        raise ProjectError(f"The configuration was not exported: {reason}") from exc
    finally:
        with contextlib.suppress(OSError):
            temporary.unlink(missing_ok=True)
    return Exported(target, list(files), skipped)
