"""What the page can ask for. No window code: tests and the self-test use it directly."""

from __future__ import annotations

import base64
import configparser
import datetime
import difflib
import hashlib
import json
import math
import os
import re
import threading
import unicodedata
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from . import __version__, browse, connect, engine, export, guide, ini_edit, templates, yaml_edit
from .project import Project, ProjectError, digest, recent_folders, remember_folder

_INTEGER = re.compile(r"[-+]?[0-9]+")
_DECIMAL = re.compile(r"[-+]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][-+]?[0-9]+)?")

# The folder a new project gets inside a folder that already holds other files.
NEW_FOLDER = "handuflow_dir"


@dataclass
class _Document:
    """An opened file as it was on disk. ``id`` is new each time a file is opened."""

    name: str
    original: bytes | None
    id: str = field(default_factory=lambda: uuid.uuid4().hex)

    @property
    def original_text(self) -> str:
        return "" if self.original is None else self.original.decode()

    @property
    def is_config(self) -> bool:
        return self.name == engine.CONFIG_FILE


@dataclass
class _Pending:
    """A reviewed change: exactly these bytes are written, or none."""

    token: str
    document: _Document
    data: bytes


class StaleError(ProjectError):
    """The command was meant for a file that is not the open one any more."""

    code = "stale"


class MissingError(ProjectError):
    """The file is gone."""

    code = "missing"


class NoProjectError(ProjectError):
    """The chosen folder is no project; ``create_here`` can make one."""

    code = "no_project"


class ExistsError(ProjectError):
    """The file is there already; the page asks whether to replace it."""

    code = "exists"


def _nothing(*args: object) -> None:
    return None


class App:
    """The commands. ``on_dirty`` is given by the window."""

    COMMANDS = (
        "start", "open_folder", "create_project", "create_here", "open_recent", "refresh",
        "open_file", "new_feed", "check", "review", "save", "dirty", "export", "connection",
        "browse", "make_folder",
    )  # fmt: skip

    def __init__(
        self,
        on_dirty: Callable[[bool], None] = _nothing,
        folder: str | None = None,
    ) -> None:
        self._on_dirty = on_dirty
        self._first_folder = folder
        self._project: Project | None = None
        self._document: _Document | None = None
        self._pending: _Pending | None = None
        # A folder without a project, which the user was asked about.
        self._candidate: Project | None = None
        self._lock = threading.RLock()
        self._dirty_lock = threading.Lock()
        self._dirty_number = 0

    def call(self, command: str, payload: str = "null") -> str:
        """Run one command. Text in, text out: ASCII JSON, so no bridge can misread it."""

        try:
            if command not in self.COMMANDS:
                raise ProjectError(f"Unknown command: {command}")
            arguments = json.loads(payload) or {}
            # Closing the window asks about unsaved changes, even while a slow check runs.
            with self._dirty_lock if command == "dirty" else self._lock:
                answer = {"ok": True, "result": getattr(self, f"_{command}")(**arguments)}
        except (ProjectError, yaml_edit.EditError, engine.EngineError) as exc:
            answer = {"ok": False, "code": getattr(exc, "code", "error"), "message": str(exc)}
        except Exception as exc:  # the page must get an answer whatever happens
            answer = {
                "ok": False,
                "code": "unexpected",
                "message": f"Unexpected error ({type(exc).__name__}): {exc}",
            }
        return json.dumps(answer)

    def finish(self) -> None:
        """Wait for a running command, such as a save, before the program ends."""

        if self._lock.acquire(timeout=30):
            self._lock.release()

    # Folder

    def _start(self) -> dict[str, Any]:
        library = engine.load_library()
        folder, self._first_folder = self._first_folder, None
        error = None
        if folder:
            try:
                self._open(folder)
            except ProjectError as exc:
                error = str(exc)
        return {
            "version": __version__,
            "library_version": library.version,
            "options": library.options,
            "not_checked": engine.NOT_CHECKED,
            "feed_steps": guide.FEED_STEPS,
            "config_steps": guide.CONFIG_STEPS,
            "step_of_rule": guide.STEP_OF_RULE,
            "step_words": guide.STEP_WORDS,
            "recent": recent_folders(),
            "project": self._refresh() if self._project else None,
            "error": error,
        }

    def _browse(self, path: str | None = None) -> dict[str, Any]:
        """The folders in ``path``; without one, beside the open project or at home."""

        if path is None:
            try:
                return browse.listing(str(self._project.root.parent if self._project else "~"))
            except ProjectError:
                return browse.listing("~")
        return browse.listing(path)

    def _make_folder(self, parent: str, name: str) -> dict[str, Any]:
        return browse.make_folder(parent, name)

    def _open_folder(self, path: str) -> dict[str, Any]:
        self._open(str(browse.folder(path)))
        return self._refresh()

    def _open_recent(self, index: int) -> dict[str, Any]:
        folders = recent_folders()
        if not 0 <= index < len(folders):
            raise ProjectError("This folder is no longer in the list.")
        self._open(folders[index])
        return self._refresh()

    def _open(self, folder: str) -> None:
        project = Project(folder)
        if not project.has_config:
            raise self._no_project(project)
        self._use(project)

    def _no_project(self, project: Project) -> ProjectError:
        """Remember the folder for ``create_here`` and say what that would do."""

        if os.path.lexists(project.root / engine.CONFIG_FILE):
            return ProjectError(f"config.ini in {project.root} cannot be opened as a file.")
        self._candidate = project
        target = self._new_root(project)
        if target != project.root:
            what = (
                f"“Create a project” can make one in the new folder {target}. It needs a folder "
                "of its own, because handu-flow accepts no other files beside a project's."
            )
        elif (project.root / engine.FEED_FOLDER).is_dir():
            what = "“Create a project” can add a config.ini and leaves the feeds as they are."
        else:
            what = "“Create a project” can set one up there."
        return NoProjectError(
            f"{project.root} has no config.ini, so it is not a handu-flow folder. {what}"
        )

    @staticmethod
    def _new_root(project: Project) -> Path:
        """Where a project goes: the folder itself, or a new one when it holds other files."""

        if (project.root / engine.FEED_FOLDER).is_dir() or not any(project.root.iterdir()):
            return project.root
        return project.root / NEW_FOLDER

    def _create_project(self, path: str) -> dict[str, Any]:
        project = Project(browse.folder(path))
        if project.has_config:
            raise ProjectError(f"{project.root} already holds a project. Open it instead.")
        if any(project.root.iterdir()):
            raise self._no_project(project)
        return self._create(project)

    def _create_here(self) -> dict[str, Any]:
        candidate, self._candidate = self._candidate, None
        if candidate is None:
            raise ProjectError("Choose a folder first.")
        root = self._new_root(candidate)
        if root != candidate.root:
            try:
                root.mkdir()
            except FileExistsError as exc:
                raise ProjectError(f"{root} already exists. Choose that folder instead.") from exc
            except OSError as exc:
                raise ProjectError(f"{root} cannot be created: {exc.strerror}") from exc
        return self._create(Project(root))

    def _create(self, project: Project) -> dict[str, Any]:
        if not (project.root / engine.FEED_FOLDER).is_dir():
            area, feed = templates.FIRST_FEED
            text = templates.FEED_TEMPLATE.format(identifier=feed)
            project.save(f"{engine.FEED_FOLDER}/{area}/{feed}.yml", text.encode(), None)
        project.save(engine.CONFIG_FILE, templates.CONFIG_TEMPLATE.encode(), None)
        self._use(project)
        return self._refresh()

    def _use(self, project: Project) -> None:
        self._project = project
        self._document = self._pending = None
        remember_folder(project.root)

    @property
    def _folder(self) -> Project:
        if self._project is None:
            raise ProjectError("Open a folder first.")
        return self._project

    def _refresh(self) -> dict[str, Any]:
        project = self._folder
        report = engine.validate(project.root)
        names = report.feeds or project.feed_names()
        return {
            "name": project.root.name,
            "folder": str(project.root),
            "feeds": [self._describe(name) for name in names],
            "report": report.to_dict(),
        }

    def _export(self, folder: str, name: str, replace: bool = False) -> dict[str, Any]:
        """Save config.ini, the feed files and their SQL files as one zip, as they are on disk."""

        project = self._folder
        name = browse.file_name(name)
        if not name.lower().endswith(".zip"):
            name += ".zip"
        target = browse.folder(folder) / name
        if os.path.lexists(target) and not replace:
            raise ExistsError(f"{target} already exists.")
        done = export.export_zip(project, target)
        return {"path": str(done.path), "files": len(done.files), "skipped": done.skipped_links}

    def _connection(self) -> dict[str, str | None]:
        return connect.connection(self._folder.root)

    def _describe(self, name: str) -> dict[str, Any]:
        identifier = load_type = source = target = None
        try:
            data = _parse((self._folder.read(name) or b"").decode())
        except (ProjectError, ValueError, yaml.YAMLError, RecursionError):
            data = None
        if isinstance(data, dict):
            identifier = _get(data, "feed_meta", "unique_identifier")
            load_type = _get(data, "load_details", "type")
            source, target = _table(data, "source"), _table(data, "target")
        return {
            "file": name,
            "identifier": identifier if isinstance(identifier, str) else None,
            "load_type": load_type if isinstance(load_type, str) else None,
            "source": source,
            "target": target,
        }

    # File

    def _open_file(self, file: str) -> dict[str, Any]:
        data = self._folder.read(file)
        if data is None:
            raise MissingError(f"{file} no longer exists.")
        try:
            data.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ProjectError(f"{file} is not UTF-8 text and cannot be edited here.") from exc
        return self._opened(_Document(file, data))

    def _new_feed(self, folder: str, name: str) -> dict[str, Any]:
        folder = folder.strip().strip("/")
        name = name.strip().removesuffix(".yml")
        file = "/".join(filter(None, (engine.FEED_FOLDER, folder, f"{name}.yml")))
        if not name:
            raise ProjectError("Give the feed a file name.")
        if self._folder.read(file) is not None:
            raise ProjectError(f"{file} already exists.")
        identifier = re.sub(r"\W+", "_", name)
        text = templates.FEED_TEMPLATE.format(identifier=identifier)
        return self._opened(_Document(file, None), text)

    def _opened(self, document: _Document, text: str | None = None) -> dict[str, Any]:
        """Make ``document`` the open file, once everything about it could be read."""

        state = self._state(document, document.original_text if text is None else text)
        self._document, self._pending = document, None
        return {
            "file": document.name,
            "id": document.id,
            "new": document.original is None,
            **state,
        }

    def _current(self, file: str, id: str) -> _Document:
        """The open file, if it is the one the page means: no command may hit another."""

        document = self._document
        if document is None or (document.name, document.id) != (file, id):
            raise StaleError(f"{file} is not the open file any more. Open it again.")
        return document

    def _state(self, document: _Document, text: str) -> dict[str, Any]:
        """The text, the values for the form (or why there is no form) and the report."""

        model, blocker = _model(text, document.is_config)
        on_disk = digest(self._folder.read(document.name))
        report = engine.validate(self._folder.root, {document.name: text.encode()})
        return {
            "text": text,
            "model": model,
            "form_blocker": blocker,
            "changed": text.encode() != document.original,
            "changed_on_disk": on_disk != digest(document.original),
            "report": report.to_dict(),
        }

    @staticmethod
    def _text(document: _Document, text: str, model: Any) -> str:
        """The new text: ``text`` as typed, or ``text`` with the form's values on top."""

        if model is None:
            return keep_line_ends(document.original_text, text)
        if document.is_config:
            return ini_edit.edit(text, model)
        return yaml_edit.edit(text, _merge(_parse(text), model), _parse)

    def _check(
        self, file: str, id: str, text: str, model: Any = None, feeds: bool = False
    ) -> dict[str, Any]:
        """``feeds``: also list the project's feeds, which another program may have changed."""

        document = self._current(file, id)
        state = self._state(document, self._text(document, text, model))
        if feeds:
            # As ``_refresh``: the library follows links to folders inside the project. The
            # report also has the open file, which may not be saved yet.
            project = self._folder
            names = state["report"]["feeds"] or project.feed_names()
            state["feeds"] = [
                self._describe(name) for name in names if project.read(name) is not None
            ]
        return state

    def _review(self, file: str, id: str, text: str, model: Any = None) -> dict[str, Any]:
        document = self._current(file, id)
        new = self._text(document, text, model)
        state = self._state(document, new)
        self._pending = _Pending(uuid.uuid4().hex, document, new.encode())
        return {
            **state,
            "token": self._pending.token,
            "diff": diff(document.original_text, new),
        }

    def _save(self, file: str, id: str, token: str) -> dict[str, Any]:
        document = self._current(file, id)
        pending = self._pending
        if pending is None or pending.token != token or pending.document is not document:
            raise ProjectError("Review the changes again before saving.")
        saved = self._folder.save(document.name, pending.data, digest(document.original))
        # The file is written: from here on nothing may look like a failed save, and the next
        # save starts from the new content.
        self._pending, self._document = None, _Document(document.name, pending.data)
        answer: dict[str, Any] = {
            "backup": str(saved.backup) if saved.backup else None,
            "note": saved.note,
            "id": self._document.id,
            "problem": None,
            "project": None,
            "opened": None,
        }
        try:
            opened = self._opened(self._document)
            answer |= {"project": self._refresh(), "opened": opened}
        except Exception as exc:
            answer["problem"] = str(exc) or type(exc).__name__
        return answer

    def _dirty(self, value: bool, number: int) -> None:
        """``number`` counts up in the page: calls can arrive in another order."""

        if number > self._dirty_number:
            self._dirty_number = number
            self._on_dirty(bool(value))


def _parse(text: str) -> object:
    return engine.load_library().load_feed_yaml(text)


def _table(data: Any, side: str) -> str | None:
    """``catalog.namespace.name`` as far as the file has it, to show in a list."""

    namespace = _get(data, side, "namespace")
    parts = [_get(data, side, "catalog")]
    parts += namespace if isinstance(namespace, list) else [namespace]
    parts.append(_get(data, side, "name"))
    return ".".join(str(part) for part in parts if part not in (None, "")) or None


def _get(data: Any, *keys: str) -> Any:
    for key in keys:
        data = data.get(key) if isinstance(data, dict) else None
    return data


# Values between Python and the page. JSON has one kind of number and no dates, so those
# travel as {"$": kind, "text": ...}. A value the page did not change keeps its Python object.


def _model(text: str, is_config: bool) -> tuple[Any, str | None]:
    if is_config:
        try:
            return ini_edit.read(text), None
        except configparser.Error as exc:
            return None, f"it is not valid INI: {exc}"
    blocker = yaml_edit.form_blocker(text)
    try:
        data = _parse(text)
    except yaml.YAMLError as exc:
        return None, f"it is not valid YAML: {exc}"
    except RecursionError:
        return None, "it is nested too deeply"
    if blocker:
        return None, blocker
    if not isinstance(data, dict):
        return None, "it is not a YAML mapping"
    try:
        return _to_page(data), None
    except yaml_edit.EditError as exc:
        return None, str(exc)
    except RecursionError:
        return None, "it is nested too deeply"


def _to_page(value: Any) -> Any:
    if isinstance(value, dict):
        names = {str(key) for key in value}
        if len(names) < len(value):
            raise yaml_edit.EditError('two keys look the same in a form, such as 1 and "1"')
        if "$" in names:
            raise yaml_edit.EditError("it has a key named $")
        return {str(key): _to_page(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_to_page(item) for item in value]
    if value is None or isinstance(value, bool | str):
        return value
    if isinstance(value, int | float):
        return {"$": "number", "text": yaml_edit.scalar(value)}
    kind = "date" if isinstance(value, datetime.date) else "other"
    return {"$": kind, "text": yaml_edit.scalar(value)}


def _from_page(value: Any) -> Any:
    if isinstance(value, dict) and "$" in value:
        text = str(value.get("text", "")).strip()
        if _INTEGER.fullmatch(text) and len(text) < 400:
            return int(text)
        if _DECIMAL.fullmatch(text) and math.isfinite(float(text)):
            return float(text)
        return text  # handu-flow's own rule says what is wrong with it
    if isinstance(value, dict):
        return {key: _from_page(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_from_page(item) for item in value]
    return value


def _merge(old: Any, page: Any) -> Any:
    """The page's values, with the original object wherever nothing changed."""

    if _to_page(old) == page:
        return old
    if isinstance(old, dict) and isinstance(page, dict) and "$" not in page:
        names = {str(key): key for key in old}
        return {
            names.get(key, key): _merge(old[names[key]], item) if key in names else _from_page(item)
            for key, item in page.items()
        }
    if isinstance(old, list) and isinstance(page, list):
        before = [json.dumps(_to_page(item), sort_keys=True) for item in old]
        after = [json.dumps(item, sort_keys=True) for item in page]
        merged: list[Any] = []
        for kind, i1, i2, j1, j2 in difflib.SequenceMatcher(
            None, before, after, False
        ).get_opcodes():
            if kind == "equal":
                merged += old[i1:i2]
                continue
            for offset, item in enumerate(page[j1:j2]):
                paired = i1 + offset < i2
                merged.append(_merge(old[i1 + offset], item) if paired else _from_page(item))
        return merged
    return _from_page(page)


def keep_line_ends(original: str, typed: str) -> str:
    """``typed`` with the line ends of ``original``: a text area turns all of them to ``\\n``.

    Lines that are still there keep their own end, new ones get the end of the line before.
    """

    def split(text: str) -> tuple[list[str], list[str]]:
        parts = re.split(r"(\r\n|\r|\n)", text)
        return parts[::2], parts[1::2]

    (before, ends), (lines, _) = split(original), split(typed)
    if set(ends) <= {"\n"}:
        return "\n".join(lines)
    if len(set(ends)) == 1:
        return ends[0].join(lines)
    known: dict[int, str] = {}
    for old, new, size in difflib.SequenceMatcher(None, before, lines).get_matching_blocks():
        for offset in range(size):
            if old + offset < len(ends):
                known[new + offset] = ends[old + offset]
    result = []
    end = ends[0]
    for number, line in enumerate(lines[:-1]):
        end = known.get(number, end)
        result += [line, end]
    return "".join([*result, lines[-1]])


def visible(text: str) -> str:
    """``text`` with control and direction characters spelled out, so none can hide."""

    return "".join(
        f"⟦U+{ord(char):04X}⟧"
        if unicodedata.category(char) in ("Cc", "Cf", "Zl", "Zp") and char != "\t"
        else char
        for char in text
    )


def diff(old: str, new: str) -> list[dict[str, Any]]:
    """The exact line changes with three lines of context: kind, line numbers, text."""

    before, after = _lines(old), _lines(new)
    rows: list[dict[str, Any]] = []

    def row(kind: str, a: int | None, b: int | None, line: str) -> None:
        text = line.removesuffix("\n")
        note = "" if line.endswith("\n") else "no line break at the end"
        rows.append({"kind": kind, "old": a, "new": b, "text": visible(text), "note": note})

    matcher = difflib.SequenceMatcher(None, before, after, False)
    for number, group in enumerate(matcher.get_grouped_opcodes(3)):
        if number:
            rows.append({"kind": "gap", "old": None, "new": None, "text": "", "note": ""})
        for kind, i1, i2, j1, j2 in group:
            if kind == "equal":
                for offset in range(i2 - i1):
                    row("same", i1 + offset + 1, j1 + offset + 1, before[i1 + offset])
                continue
            for index in range(i1, i2):
                row("removed", index + 1, None, before[index])
            for index in range(j1, j2):
                row("added", None, index + 1, after[index])
    return rows


def _lines(text: str) -> list[str]:
    """Split at ``\\n`` only; ``\\r\\n`` files show no ``\\r`` unless line endings are mixed."""

    if "\r\n" in text and text.count("\r") == text.count("\r\n") == text.count("\n"):
        text = text.replace("\r\n", "\n")
    return [part for part in re.split(r"(?<=\n)", text) if part]


def _base64(path: Path) -> str:
    return base64.b64encode(path.read_bytes()).decode()


def page() -> str:
    """The whole page as one text: nothing is loaded from a server or from disk."""

    folder = Path(__file__).parent / "ui"
    html, css, script = (
        (folder / name).read_text(encoding="utf-8") for name in ("index.html", "app.css", "app.js")
    )

    logo = _base64(folder / "logo.png")

    # The same letters on every system. The page may load nothing, so they are part of it.
    fonts = "".join(
        f"@font-face {{ font-family: {family!r}; font-weight: {weight}; src: "
        f"url(data:font/woff2;base64,{_base64(folder / 'fonts' / name)}) format('woff2'); }}\n"
        for family, weight, name in (
            ("IBM Plex Sans", 400, "IBMPlexSans-Regular.woff2"),
            ("IBM Plex Sans", 600, "IBMPlexSans-SemiBold.woff2"),
            ("IBM Plex Mono", 400, "IBMPlexMono-Regular.woff2"),
        )
    )
    css = fonts + css

    def source(content: str) -> str:
        return (
            "'sha256-" + base64.b64encode(hashlib.sha256(content.encode()).digest()).decode() + "'"
        )

    return (
        html.replace("{{logo}}", f"data:image/png;base64,{logo}")
        .replace("{{style_hash}}", source(css))
        .replace("{{script_hash}}", source(script))
        .replace("{{style}}", css)
        .replace("{{script}}", script)
    )
