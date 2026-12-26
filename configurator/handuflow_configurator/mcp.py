"""An MCP server on standard input and output, for one project folder.

An AI application starts it as ``--mcp <folder>``. It opens no port and uses no network. It
reads and writes what the window can: config.ini and the feed files of that one folder.
Nothing is written without ``preview_change`` first, and ``save_change`` writes exactly the
bytes that were previewed, or nothing when the file changed meanwhile.

It speaks protocol 2026-07-28, where every request names its version, and the versions
before it, which start with ``initialize``.
"""

from __future__ import annotations

import json
import re
import sys
import uuid
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, BinaryIO, TextIO

from . import __version__, engine, guide
from .app import diff, keep_line_ends
from .project import MAX_FILE_BYTES, Project, ProjectError, digest

MODERN = "2026-07-28"
LEGACY = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
KEPT_PREVIEWS = 20
_META = "io.modelcontextprotocol/"

INSTRUCTIONS = """\
Edits the configuration of one handu-flow project: config.ini and the feed files (YAML) under \
feed_configuration. handu-flow is the Framework for Lakehouse Orchestration and Workflows; it \
loads Delta Lake tables with PySpark. This server edits configuration only and runs no loads.

Start with get_project. Before writing settings you are not sure of, call get_reference. To \
change a file: read_file, then preview_change with the version you read, then show the user \
the diff and the problems, then save_change. A wrong load type, key or table name can damage \
data in the next run, so do not guess these: ask the user. The checks cannot see the tables; \
get_project lists what only a real run can find out.\
"""


class ToolError(Exception):
    """The model can read this message and try again."""


class _RpcError(Exception):
    def __init__(self, code: int, message: str, data: object = None) -> None:
        super().__init__(message)
        self.code, self.data = code, data


@dataclass(frozen=True)
class _Preview:
    file: str
    data: bytes
    expected: str | None
    problems: int


_FILE = {
    "type": "string",
    "description": "config.ini, or a feed file such as feed_configuration/sales/orders.yml",
}


def _tool(
    name: str, title: str, description: str, properties: dict[str, Any], required: list[str],
    writes: bool = False,
) -> dict[str, Any]:  # fmt: skip
    return {
        "name": name,
        "title": title,
        "description": description,
        "inputSchema": {
            "type": "object",
            "properties": properties,
            "required": required,
            "additionalProperties": False,
        },
        "annotations": {
            "title": title,
            "readOnlyHint": not writes,
            "destructiveHint": writes,
            "idempotentHint": not writes,
            "openWorldHint": False,
        },
    }


TOOLS = [
    _tool(
        "get_project", "Look at the project",
        "The project's files, every problem handu-flow's own validation finds in them, and "
        "what only a real run can check.",
        {}, [],
    ),
    _tool(
        "get_reference", "Look up settings",
        "The settings of a file with their meaning and allowed values: every section of "
        "config.ini, or every key of a feed file.",
        {"about": {"type": "string", "enum": ["config", "feed"]}}, ["about"],
    ),
    _tool(
        "read_file", "Read a file",
        "The text of config.ini or of one feed file, and its version, which preview_change "
        "needs.",
        {"file": _FILE}, ["file"],
    ),
    _tool(
        "preview_change", "Preview a change",
        "Checks a change and writes nothing. Returns the changed lines, the problems of the "
        "whole project with the change in place, and a change_id for save_change. Give either "
        "replacements (best for an existing file: everything else stays as it is) or the whole "
        "text. Leave out version only to create a new feed file.",
        {
            "file": _FILE,
            "version": {"type": "string", "description": "The version read_file returned"},
            "replacements": {
                "type": "array",
                "minItems": 1,
                "description": "Applied in order",
                "items": {
                    "type": "object",
                    "properties": {
                        "old": {
                            "type": "string",
                            "description": "Text that occurs exactly once in the file",
                        },
                        "new": {"type": "string"},
                    },
                    "required": ["old", "new"],
                    "additionalProperties": False,
                },
            },
            "text": {"type": "string", "description": "The whole new text of the file"},
        },
        ["file"],
    ),
    _tool(
        "save_change", "Save a previewed change",
        "Writes exactly what preview_change showed. Refused when the file changed since. The "
        "previous version of the file is kept as a backup.",
        {
            "change_id": {"type": "string"},
            "save_with_problems": {
                "type": "boolean",
                "description": "Needed when the preview had problems. handu-flow will not run "
                "until they are fixed, so use it only for a step of a larger change.",
            },
        },
        ["change_id"], writes=True,
    ),
]  # fmt: skip


class Tools:
    """What the tools do, without the protocol."""

    def __init__(self, project: Project) -> None:
        self._project = project
        self._previews: OrderedDict[str, _Preview] = OrderedDict()

    def call(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        schema = next(tool["inputSchema"] for tool in TOOLS if tool["name"] == name)
        _check(arguments, schema, "")
        try:
            result: dict[str, Any] = getattr(self, f"_{name}")(**arguments)
            return result
        except (ProjectError, engine.EngineError) as exc:
            raise ToolError(str(exc)) from exc

    def _get_project(self) -> dict[str, Any]:
        report = engine.validate(self._project.root)
        library = engine.load_library()
        return {
            "folder": str(self._project.root),
            "handu_flow_version": library.version,
            "files": [engine.CONFIG_FILE, *(report.feeds or self._project.feed_names())],
            **_checked(report),
            "only_a_real_run_can_check": list(engine.NOT_CHECKED),
        }

    def _get_reference(self, about: str) -> dict[str, Any]:
        library = engine.load_library()
        if about == "config":
            sections = {
                name: sorted(keys) for name, keys in library.known_keys.items() if name.isupper()
            }
            return {"steps": guide.CONFIG_STEPS, "known_keys": sections}
        keys = {
            name or "top level": sorted(names)
            for name, names in library.known_keys.items()
            if not name.isupper()
        }
        return {
            "steps": guide.FEED_STEPS,
            "known_keys": keys,
            "allowed_values": dict(library.options),
        }

    def _read_file(self, file: str) -> dict[str, Any]:
        data = self._project.read(file)
        if data is None:
            raise ToolError(f"{file} does not exist. get_project lists the files.")
        return {"file": file, "version": digest(data), "text": _decode(file, data)}

    def _preview_change(
        self,
        file: str,
        version: str | None = None,
        replacements: list[dict[str, str]] | None = None,
        text: str | None = None,
    ) -> dict[str, Any]:
        if (replacements is None) == (text is None):
            raise ToolError("Give either replacements or text.")
        old = self._project.read(file)
        if old is None and version is not None:
            raise ToolError(f"{file} does not exist any more.")
        if old is not None and version is None:
            raise ToolError(f"{file} exists. Read it first and give its version.")
        if old is not None and version != digest(old):
            raise ToolError(f"{file} has changed since you read it. Read it again.")
        before = "" if old is None else _decode(file, old)
        if text is None:
            text = _replace(before, replacements or [])
        after = keep_line_ends(before, text)
        try:
            data = after.encode()
        except UnicodeEncodeError as exc:
            raise ToolError("The text holds characters that cannot be saved as UTF-8.") from exc
        if len(data) > MAX_FILE_BYTES:
            raise ToolError("The text is larger than 1 MB.")
        if data == old:
            return {"file": file, "changed": False}
        report = engine.validate(self._project.root, {file: data})
        change = uuid.uuid4().hex
        self._previews[change] = _Preview(file, data, digest(old), len(report.problems))
        while len(self._previews) > KEPT_PREVIEWS:
            self._previews.popitem(last=False)
        return {
            "folder": str(self._project.root),
            "file": file,
            "changed": True,
            "change_id": change,
            "new_file": old is None,
            "diff": _diff_text(before, after),
            **_checked(report),
        }

    def _save_change(self, change_id: str, save_with_problems: bool = False) -> dict[str, Any]:
        preview = self._previews.get(change_id)
        if preview is None:
            raise ToolError("There is no such preview any more. Call preview_change again.")
        if preview.problems and not save_with_problems:
            raise ToolError(
                f"The preview had {preview.problems} problem(s), so nothing was saved. Fix them, "
                "or set save_with_problems if this is one step of a larger change."
            )
        if not save_with_problems:
            # Another file may have been saved since the preview, here or in the window.
            now = engine.validate(self._project.root, {preview.file: preview.data})
            if now.problems:
                found = "; ".join(f"{p.code} {p.message}" for p in now.problems[:5])
                raise ToolError(
                    "The project has changed since the preview, and this change now has "
                    f"{len(now.problems)} problem(s), so nothing was saved: {found}. "
                    "Call preview_change again."
                )
        saved = self._project.save(preview.file, preview.data, preview.expected)
        # Written: from here on nothing may look like a failed save.
        del self._previews[change_id]
        answer: dict[str, Any] = {
            "folder": str(self._project.root),
            "saved": preview.file,
            "version": digest(preview.data),
            "backup": str(saved.backup) if saved.backup else None,
            "note": saved.note,
        }
        try:
            answer |= _checked(engine.validate(self._project.root))
        except Exception as exc:
            answer["note"] = f"Saved, but the project could not be checked again: {exc}"
        return answer


def _check(value: Any, schema: dict[str, Any], where: str) -> None:
    """The part of JSON Schema that ``TOOLS`` uses."""

    kinds: dict[str, type] = {"object": dict, "array": list, "string": str, "boolean": bool}
    if not isinstance(value, kinds[schema["type"]]):
        raise ToolError(f"{where or 'The arguments'} must be of type {schema['type']}.")
    if "enum" in schema and value not in schema["enum"]:
        raise ToolError(f"{where} must be one of: {', '.join(schema['enum'])}.")
    if isinstance(value, dict):
        prefix = f"{where}." if where else ""
        for name in schema["required"]:
            if name not in value:
                raise ToolError(f"{prefix}{name} is missing.")
        for name, item in value.items():
            if name not in schema["properties"]:
                raise ToolError(f"{prefix}{name} is not an argument of this tool.")
            _check(item, schema["properties"][name], f"{prefix}{name}")
    if isinstance(value, list):
        if len(value) < schema.get("minItems", 0):
            raise ToolError(f"{where} is empty.")
        for number, item in enumerate(value):
            _check(item, schema["items"], f"{where}[{number}]")


def _decode(file: str, data: bytes) -> str:
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ToolError(f"{file} is not UTF-8 text and cannot be edited here.") from exc


def _replace(text: str, replacements: list[dict[str, str]]) -> str:
    """Line ends do not matter here: ``keep_line_ends`` gives each line its own back."""

    def plain(value: str) -> str:
        return re.sub(r"\r\n|\r", "\n", value)

    text = plain(text)
    for number, replacement in enumerate(replacements, 1):
        old = plain(replacement["old"])
        found = text.count(old) if old else 0
        # Overlapping matches count too: "aa" is not unique in "aaa".
        if found == 1 and text.find(old, text.find(old) + 1) >= 0:
            found = 2
        if found != 1:
            what = "does not occur" if not found else "occurs more than once"
            raise ToolError(f"The old text of replacement {number} {what} in the file.")
        text = text.replace(old, plain(replacement["new"]))
    return text


def _diff_text(before: str, after: str) -> str:
    signs = {"added": "+", "removed": "-", "same": " "}
    return "\n".join(
        "..."
        if row["kind"] == "gap"
        else signs[row["kind"]] + row["text"] + (f"  ({row['note']})" if row["note"] else "")
        for row in diff(before, after)
    )


def _checked(report: engine.Report) -> dict[str, Any]:
    found = report.to_dict()
    return {
        "valid": found["ok"],
        "problems": [
            {key: problem[key] for key in ("code", "message", "file", "detail") if problem[key]}
            for problem in found["problems"]
        ],
        "feeds_not_checked_until_config_ini_is_fixed": found["stopped_at_config"],
        "links_not_read": found["skipped_links"],
    }


class Server:
    """The protocol: one JSON message in, one or no JSON message out."""

    def __init__(self, tools: Tools) -> None:
        self._tools = tools
        self._legacy = False  # the client opened with ``initialize``

    def answer(self, line: bytes) -> str | None:
        try:
            message = json.loads(line)
        except (ValueError, RecursionError):
            return _text(_failure(None, -32700, "This is not JSON."))
        if isinstance(message, list):  # allowed by protocol 2025-03-26
            answers = [found for found in map(self._one, message) if found is not None]
            if not message:
                return _text(_failure(None, -32600, "The list of requests is empty."))
            return _text(answers) if answers else None
        found = self._one(message)
        return None if found is None else _text(found)

    def _one(self, message: Any) -> dict[str, Any] | None:
        if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
            return _failure(None, -32600, "This is not a JSON-RPC 2.0 message.")
        identity, method = message.get("id"), message.get("method")
        if "id" not in message or method is None:  # a notification, or an answer to nothing
            return None
        if isinstance(identity, bool) or not isinstance(identity, str | int):
            return _failure(None, -32600, "The id must be a text or a whole number.")
        try:
            params = message.get("params", {})
            if not isinstance(method, str) or not isinstance(params, dict):
                raise _RpcError(-32600, "method must be a text and params an object.")
            return {"jsonrpc": "2.0", "id": identity, "result": self._result(method, params)}
        except _RpcError as exc:
            return _failure(identity, exc.code, str(exc), exc.data)
        except Exception as exc:  # one bad request must not end the server
            print(f"handu-flow: {type(exc).__name__}: {exc}", file=sys.stderr)
            return _failure(identity, -32603, f"Unexpected error ({type(exc).__name__}): {exc}")

    def _result(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        about = {"name": "handu-flow-configurator", "version": __version__}
        if method == "initialize":
            self._legacy = True
            wanted = params.get("protocolVersion")
            return {
                "protocolVersion": wanted if wanted in LEGACY else LEGACY[0],
                "capabilities": {"tools": {}},
                "serverInfo": about | {"title": "handu-flow configurator"},
                "instructions": INSTRUCTIONS,
            }
        modern = self._modern(params)
        if method == "ping" and not modern:
            return {}
        if method == "server/discover" and modern:
            return {
                "resultType": "complete",
                "supportedVersions": [MODERN],
                "capabilities": {"tools": {}},
                "instructions": INSTRUCTIONS,
                "ttlMs": 3_600_000,
                "cacheScope": "public",
                "_meta": {f"{_META}serverInfo": about},
            }
        if method == "tools/list":
            more = {"resultType": "complete", "ttlMs": 3_600_000, "cacheScope": "public"}
            return {"tools": TOOLS} | (more if modern else {})
        if method == "tools/call":
            return self._call(params) | ({"resultType": "complete"} if modern else {})
        raise _RpcError(-32601, f"Method not found: {method}")

    def _modern(self, params: dict[str, Any]) -> bool:
        """Whether the request follows ``MODERN``; an error when it follows nothing."""

        meta = params.get("_meta")
        meta = meta if isinstance(meta, dict) else {}
        version = meta.get(f"{_META}protocolVersion")
        if version is None and self._legacy:
            return False
        if not isinstance(version, str):
            raise _RpcError(-32602, f"_meta must name {_META}protocolVersion.")
        if version != MODERN:
            raise _RpcError(
                -32022,
                "Unsupported protocol version",
                {"supported": [MODERN, *LEGACY], "requested": version},
            )
        if not isinstance(meta.get(f"{_META}clientCapabilities"), dict):
            raise _RpcError(-32602, f"_meta must hold {_META}clientCapabilities.")
        return True

    def _call(self, params: dict[str, Any]) -> dict[str, Any]:
        name, arguments = params.get("name"), params.get("arguments")
        if name not in [tool["name"] for tool in TOOLS]:
            raise _RpcError(-32602, f"Unknown tool: {name}")
        try:
            result = self._tools.call(str(name), {} if arguments is None else arguments)
        except ToolError as exc:
            return {"content": [{"type": "text", "text": str(exc)}], "isError": True}
        text = json.dumps(result, ensure_ascii=False, indent=1)
        return {
            "content": [{"type": "text", "text": text}],
            "structuredContent": result,
            "isError": False,
        }


def _failure(identity: Any, code: int, message: str, data: object = None) -> dict[str, Any]:
    error: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        error["data"] = data
    return {"jsonrpc": "2.0", "id": identity, "error": error}


def _text(answer: Any) -> str:
    # ASCII and one line, whatever a file holds.
    return json.dumps(answer)


def serve(folder: str, source: BinaryIO, target: BinaryIO, log: TextIO) -> int:
    """Answer requests until ``source`` ends."""

    try:
        project = Project(folder)
        if not project.has_config:
            raise ProjectError(f"{project.root} has no config.ini, so it is no handu-flow folder.")
        engine.load_library()
    except (ProjectError, engine.EngineError) as exc:
        print(f"handu-flow: {exc}", file=log, flush=True)
        return 2
    server = Server(Tools(project))
    try:
        for line in source:
            if line.strip() and (answer := server.answer(line)) is not None:
                target.write(answer.encode() + b"\n")
                target.flush()
    except (BrokenPipeError, KeyboardInterrupt):  # the application has gone
        pass
    return 0


def run(folder: str, say: Callable[[str], None]) -> int:
    if sys.stdin is None or sys.stdout is None or sys.stderr is None:
        say(
            "An AI application must start handu-flow-configurator-console.exe instead, which is "
            "in the same folder."
        )
        return 2
    source, target = sys.stdin.buffer, sys.stdout.buffer
    # Only messages may reach the client: anything the library prints goes to the log.
    sys.stdout = sys.stderr
    return serve(folder, source, target, sys.stderr)
