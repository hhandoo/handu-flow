"""The opened folder: which files may be touched, and how they are written."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path, PurePath, PureWindowsPath

from .engine import CONFIG_FILE, FEED_FOLDER, is_inside

MAX_FILE_BYTES = 1024 * 1024
KEPT_BACKUPS = 20
KEPT_RECENT = 6
DATA_FOLDER_VARIABLE = "HANDUFLOW_CONFIGURATOR_HOME"
_FORBIDDEN = re.compile(r'[\x00-\x1f\\:*?"<>|]')


class ProjectError(Exception):
    """A file operation was refused; the message is for the user."""

    code = "refused"


class ConflictError(ProjectError):
    """The file on disk is not the one that was opened."""

    code = "conflict"


@dataclass(frozen=True)
class Saved:
    """The backup of the old file, and what the user should know about the new one."""

    backup: Path | None = None
    note: str | None = None


def data_folder() -> Path:
    """The app's own per-user folder: backups and the list of recent folders."""

    if os.environ.get(DATA_FOLDER_VARIABLE):
        return Path(os.environ[DATA_FOLDER_VARIABLE])
    if sys.platform == "win32":
        base = Path(os.environ.get("LOCALAPPDATA") or Path.home() / "AppData" / "Local")
        return base / "handu-flow configurator"
    if sys.platform == "darwin":
        return Path.home() / "Library" / "Application Support" / "handu-flow configurator"
    base = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local" / "state")
    return base / "handu-flow-configurator"


def digest(data: bytes | None) -> str | None:
    return None if data is None else hashlib.sha256(data).hexdigest()


class Project:
    def __init__(self, folder: str | Path) -> None:
        try:
            self.root = Path(folder).resolve(strict=True)
        except (OSError, RuntimeError) as exc:
            raise ProjectError(f"The folder cannot be opened: {folder}") from exc
        if not self.root.is_dir():
            raise ProjectError(f"This is not a folder: {folder}")

    @property
    def has_config(self) -> bool:
        return (self.root / CONFIG_FILE).is_file()

    def feed_names(self) -> list[str]:
        """The feed files when config.ini cannot be used (the library then lists none)."""

        found = (self.root / FEED_FOLDER).rglob("*")
        return sorted(
            path.relative_to(self.root).as_posix()
            for path in found
            if path.name.lower().endswith(".yml") and is_inside(self.root, path)
        )

    def path(self, name: str) -> Path:
        """The real path of config.ini or of a feed file; anything else is refused."""

        parts = name.split("/")
        allowed = name == CONFIG_FILE or (
            len(parts) > 1 and parts[0] == FEED_FOLDER and name.lower().endswith(".yml")
        )
        if (
            not allowed
            or _FORBIDDEN.search(name)
            or any(
                part in ("", ".", "..") or part != part.strip(" ") or part.endswith(".")
                for part in parts
            )
        ):
            raise ProjectError(f"This is not a configuration file of the folder: {name}")
        path = self.root.joinpath(*parts)
        if not is_inside(self.root, path):
            raise ProjectError(f"{name} is a link that leads out of the opened folder.")
        return path.resolve()

    def read(self, name: str) -> bytes | None:
        """The bytes of a file, or None when it does not exist."""

        path = self.path(name)
        try:
            if path.stat().st_size > MAX_FILE_BYTES:
                raise ProjectError(f"{name} is larger than 1 MB; edit it in a text editor.")
            return path.read_bytes()
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise ProjectError(f"{name} cannot be read: {exc.strerror}") from exc

    def save(self, name: str, data: bytes, expected: str | None) -> Saved:
        """Replace ``name`` with ``data`` in one step, keeping a backup of the old file.

        ``expected`` is the digest of the file that was opened (None: no file). Another
        content on disk raises ConflictError and nothing is written.
        """

        path = self.path(name)
        self._unchanged(name, expected)
        old = self.read(name)
        if old is not None and not os.access(path, os.W_OK):
            raise ProjectError(f"{name} is read-only.")

        backup = note = None
        created: list[Path] = []
        # A name the directory rules accept, and no feed: a run that starts now ignores it.
        temporary = path.parent / f"hf_tmp_{uuid.uuid4().hex}.tmp"
        try:
            if old is not None:
                backup = self._backup(name, old)
            for folder in reversed(path.parents):
                if not folder.exists():
                    folder.mkdir()
                    created.append(folder)
            with temporary.open("xb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            if old is not None:
                if not _copy_mode(path, temporary):
                    note = (
                        f"The Linux permissions of {name} could not be kept. If it had special "
                        "ones, set them again with chmod."
                    )
            self._unchanged(name, expected)
            if old is None:
                _move_new(temporary, path)
            else:
                os.replace(temporary, path)
        except OSError as exc:
            for folder in reversed(created):
                with contextlib.suppress(OSError):
                    temporary.unlink(missing_ok=True)
                    folder.rmdir()
            if isinstance(exc, FileExistsError):
                raise ConflictError(f"{name} was created by another program meanwhile.") from exc
            raise ProjectError(f"{name} was not saved: {exc.strerror or exc}") from exc
        finally:
            with contextlib.suppress(OSError):
                temporary.unlink(missing_ok=True)
        return Saved(backup, note)

    def _unchanged(self, name: str, expected: str | None) -> None:
        if digest(self.read(name)) != expected:
            raise ConflictError(f"{name} was changed by another program since you opened it.")

    def _backup(self, name: str, data: bytes) -> Path:
        """Copy the old content to the app's own folder.

        Not next to the file: handu-flow rejects a project folder that holds names such as
        ``config.ini.bak`` (HF-VALIDATION-013).
        """

        project = hashlib.sha256(str(self.root).encode()).hexdigest()[:12]
        folder = data_folder() / "backups" / f"{self.root.name}_{project}" / name
        folder.mkdir(parents=True, exist_ok=True, mode=0o700)
        # The number gives the order: a clock can be set back, and local time repeats an hour.
        number = max(map(_number, folder.iterdir()), default=0) + 1
        while True:
            stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            path = folder / f"{number:06d}_{stamp}{Path(name).suffix}"
            try:
                with path.open("xb") as handle:
                    handle.write(data)
                break
            except FileExistsError:  # another window of the app
                number += 1
        old = sorted((p for p in folder.iterdir() if p != path and p.is_file()), key=_number)
        for entry in old[: 1 - KEPT_BACKUPS]:
            entry.unlink(missing_ok=True)
        return path


def _number(backup: Path) -> int:
    found = re.match(r"[0-9]+(?=_)", backup.name)
    return int(found[0]) if found else 0


def wsl_place(path: PurePath) -> tuple[str, str] | None:
    """The distribution and the Linux path of a file under ``\\\\wsl.localhost``."""

    # Long paths are written \\\\?\\UNC\\server\\share.
    path = PureWindowsPath(re.sub(r"(?i)^\\\\\?\\UNC\\", lambda _: "\\\\", str(path)))
    host, _, share = path.drive.lstrip("\\").partition("\\")
    if host.lower() not in ("wsl.localhost", "wsl$") or not share:
        return None
    return share, "/" + "/".join(path.parts[1:])


def _copy_mode(source: Path, target: Path) -> bool:
    """Give ``target`` the permissions of ``source``; False when that did not work.

    Windows cannot read or set the Linux permissions of a file in WSL, and a new file gets
    the default ones. So ``chmod`` of the distribution, which is running, copies them.
    """

    shutil.copymode(source, target)
    if sys.platform != "win32":
        return True
    old, new = wsl_place(source), wsl_place(target)
    if old is None or new is None:
        return True
    command = [
        str(Path(os.environ.get("SYSTEMROOT", r"C:\Windows")) / "System32" / "wsl.exe"),
        "--distribution", old[0], "--exec", "chmod", f"--reference={old[1]}", "--", new[1],
    ]  # fmt: skip
    try:
        done = subprocess.run(
            # No pipes: on Windows the time limit does not cover waiting for them to close.
            command, timeout=15, creationflags=subprocess.CREATE_NO_WINDOW,
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )  # fmt: skip
    except (OSError, subprocess.SubprocessError):
        return False
    return done.returncode == 0


def _move_new(temporary: Path, path: Path) -> None:
    """Give ``temporary`` its final name; FileExistsError when the name is taken."""

    if sys.platform == "win32":
        os.rename(temporary, path)
        return
    try:
        os.link(temporary, path)
    except FileExistsError:
        raise
    except OSError:  # a file system without hard links
        if path.exists():
            raise FileExistsError(path) from None
        os.rename(temporary, path)


def recent_folders() -> list[str]:
    try:
        stored = json.loads((data_folder() / "recent.json").read_text(encoding="utf-8"))
        return [entry for entry in stored if isinstance(entry, str)][:KEPT_RECENT]
    except (OSError, ValueError, TypeError):
        return []


def remember_folder(folder: Path) -> None:
    entries = [str(folder), *(entry for entry in recent_folders() if entry != str(folder))]
    # The list is a convenience: failing to store it must not stop the work.
    with contextlib.suppress(OSError):
        home = data_folder()
        home.mkdir(parents=True, exist_ok=True, mode=0o700)
        temporary = home / f"recent_{uuid.uuid4().hex}.tmp"
        temporary.write_text(json.dumps(entries[:KEPT_RECENT]), encoding="utf-8")
        os.replace(temporary, home / "recent.json")
