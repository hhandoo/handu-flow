"""``--self-test``: exercise the installed app without a window and without a project."""

from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import time
import zipfile
from pathlib import Path
from typing import Any


def run(target: str) -> int:
    started = time.perf_counter()
    report: dict[str, Any] = {"ok": False, "steps_ms": {}}
    last = started

    def step(name: str) -> None:
        nonlocal last
        now = time.perf_counter()
        report["steps_ms"][name] = round((now - last) * 1000, 1)
        last = now

    try:
        from . import __version__
        from .app import App, page
        from .engine import load_library
        from .project import DATA_FOLDER_VARIABLE

        step("import app")
        library = load_library()
        step("load handu-flow validators")
        report["version"], report["handu_flow"] = __version__, library.version
        report["page_bytes"] = len(page())
        step("read page")

        with tempfile.TemporaryDirectory(prefix="hf_configurator_") as temporary:
            os.environ[DATA_FOLDER_VARIABLE] = str(Path(temporary) / "data")
            folder = Path(temporary) / "project"
            folder.mkdir()
            zip_file = Path(temporary) / "export.zip"
            app = App()

            def call(command: str, **arguments: Any) -> Any:
                answer = json.loads(app.call(command, json.dumps(arguments)))
                if not answer["ok"]:
                    raise AssertionError(f"{command}: {answer['message']}")
                return answer["result"]

            call("start")
            project = call("create_project", path=str(folder))
            expect(project["report"]["ok"], f"template is invalid: {project['report']}")
            step("create and validate a project")
            opened = call("open_file", file=project["feeds"][0]["file"])
            opened["model"]["feed_meta"]["vacuum_hours"] = {"$": "number", "text": "1"}
            file = {"file": opened["file"], "id": opened["id"]}
            review = call("review", **file, text=opened["text"], model=opened["model"])
            codes = [problem["code"] for problem in review["report"]["problems"]]
            expect(codes == ["HF-VALIDATION-028"], f"wrong codes: {codes}")
            changed = [row["kind"] for row in review["diff"] if row["kind"] != "same"]
            expect(changed == ["removed", "added"], f"wrong diff: {changed}")
            call("save", **file, token=review["token"])
            step("edit, review and save a feed")

            exported = call("export", folder=temporary, name=zip_file.name)
            with zipfile.ZipFile(zip_file) as archive:
                expect(archive.testzip() is None, "the zip is damaged")
                expect(len(archive.namelist()) == exported["files"] == 2, "wrong files in the zip")
            step("export a zip")
            check_mcp(folder)
            step("answer an AI application")

        if sys.platform == "win32":
            # Loads .NET and the WebView2 library; creates no window.
            from .window import windows_renderer_ready

            report["webview2_available"] = windows_renderer_ready()
        if sys.platform != "win32" or report["webview2_available"]:
            from .window import lock_first_page

            lock_first_page()
            step("load the window library")
        expect("pyspark" not in sys.modules, "pyspark was imported")
        report["ok"] = True
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
    report["total_ms"] = round((time.perf_counter() - started) * 1000, 1)

    text = json.dumps(report, indent=2)
    if target == "-":
        if sys.stdout is not None:
            print(text)
    else:
        Path(target).write_text(text + "\n", encoding="utf-8")
    return 0 if report["ok"] else 1


def check_mcp(folder: Path) -> None:
    """One conversation with the MCP server, without a second process."""

    from .mcp import serve

    requests: list[dict[str, object]] = [
        {"id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
        {"method": "notifications/initialized"},
        {"id": 2, "method": "tools/call", "params": {"name": "get_project"}},
    ]
    source = io.BytesIO(
        b"".join(json.dumps({"jsonrpc": "2.0"} | item).encode() + b"\n" for item in requests)
    )
    target = io.BytesIO()
    expect(serve(str(folder), source, target, io.StringIO()) == 0, "the MCP server failed")
    answers = [json.loads(line) for line in target.getvalue().splitlines()]
    expect([answer["id"] for answer in answers] == [1, 2], f"wrong answers: {answers}")
    files = answers[1]["result"]["structuredContent"]["files"]
    expect(files[0] == "config.ini" and len(files) == 2, f"wrong files: {files}")


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)
