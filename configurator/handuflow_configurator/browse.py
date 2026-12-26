"""Folders for the app's own folder dialog: names only, no file is opened."""

from __future__ import annotations

import os
import re
import sys
from pathlib import Path
from typing import Any

from .engine import CONFIG_FILE
from .project import ProjectError

MAX_FOLDERS = 1000
_FORBIDDEN = re.compile(r'[\x00-\x1f\\/:*?"<>|]')


def _places() -> list[dict[str, str]]:
    """Where to start: home, and the drives or the root of the file system."""

    home = Path.home()
    found = [("Home", home)]
    found += [(name, home / name) for name in ("Documents", "Desktop") if (home / name).is_dir()]
    if sys.platform == "win32":
        found += [(drive, Path(drive)) for drive in os.listdrives()]
        found += [(f"WSL {name}", Path(rf"\\wsl.localhost\{name}")) for name in _distributions()]
    else:
        found.append(("Computer", Path("/")))
    return [{"name": name, "path": str(path)} for name, path in found]


def _distributions() -> list[str]:
    """The Linux distributions of WSL, from the registry: asking WSL would start it."""

    if sys.platform != "win32":
        return []
    import winreg

    names: list[str] = []
    try:
        key = r"Software\Microsoft\Windows\CurrentVersion\Lxss"
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, key) as lxss:
            for index in range(winreg.QueryInfoKey(lxss)[0]):
                with winreg.OpenKey(lxss, winreg.EnumKey(lxss, index)) as entry:
                    names.append(str(winreg.QueryValueEx(entry, "DistributionName")[0]))
    except OSError:
        pass
    return sorted(names)


def folder(path: str) -> Path:
    """The folder a user typed or chose."""

    try:
        chosen = Path(path.strip()).expanduser()
        if not chosen.is_absolute():
            raise ProjectError("Give the whole path of the folder, from the start.")
        if not chosen.is_dir():
            raise ProjectError(f"There is no folder {chosen}.")
    except (OSError, ValueError, RuntimeError) as exc:
        raise ProjectError(f"The folder cannot be opened: {path}") from exc
    return chosen


def listing(path: str) -> dict[str, Any]:
    """The folders in ``path``, without hidden ones; typing the path of one works."""

    here = folder(path)
    names = []
    try:
        with os.scandir(here) as entries:
            for entry in entries:
                try:
                    if not entry.name.startswith((".", "$")) and entry.is_dir():
                        names.append(entry.name)
                except OSError:  # a link that cannot be followed
                    continue
    except OSError as exc:
        raise ProjectError(f"{here} cannot be read: {exc.strerror or exc}") from exc
    names.sort(key=str.casefold)
    return {
        "path": str(here),
        "parent": None if here.parent == here else str(here.parent),
        "project": (here / CONFIG_FILE).is_file(),
        "folders": [{"name": name, "path": str(here / name)} for name in names[:MAX_FOLDERS]],
        "more": max(0, len(names) - MAX_FOLDERS),
        "places": _places(),
    }


def file_name(name: str) -> str:
    """A name typed by the user, if it is one name and not a path."""

    name = name.strip()
    if not name or name in (".", "..") or _FORBIDDEN.search(name) or name.endswith("."):
        raise ProjectError(f"This cannot be a name: {name or '(empty)'}")
    return name


def make_folder(parent: str, name: str) -> dict[str, Any]:
    new = folder(parent) / file_name(name)
    try:
        new.mkdir()
    except FileExistsError as exc:
        raise ProjectError(f"{new} already exists.") from exc
    except OSError as exc:
        raise ProjectError(f"{new} cannot be created: {exc.strerror or exc}") from exc
    return listing(str(new))
