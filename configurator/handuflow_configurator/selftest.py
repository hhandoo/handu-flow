"""``--self-test``: exercise the installed app without a window and without a project."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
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
            app = App(lambda: str(folder))

            def call(command: str, **arguments: Any) -> Any:
                answer = json.loads(app.call(command, json.dumps(arguments)))
                if not answer["ok"]:
                    raise AssertionError(f"{command}: {answer['message']}")
                return answer["result"]

            call("start")
            project = call("create_project")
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

        if sys.platform == "win32":
            # Loads .NET and the WebView2 library; creates no window.
            from .window import stay_on_first_page, windows_renderer_ready

            report["webview2_available"] = windows_renderer_ready()
            if report["webview2_available"]:
                from webview.platforms.edgechromium import EdgeChrome

                stay_on_first_page(EdgeChrome)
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


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)
