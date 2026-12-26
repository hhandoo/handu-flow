"""The Python side of tests/ui/check.mjs: the real App behind lines of JSON.

First line out: the page, and the script pywebview injects into it. Then one answer per
line in, built exactly as ``webview.util.js_bridge_call`` builds it.
"""

import json
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace

from handuflow_configurator import project as project_module
from handuflow_configurator.app import App, page
from handuflow_configurator.frame import Frame
from handuflow_configurator.window import Bridge

HOSTILE = '</script><img src=x onerror="window.hacked=1"><b>x</b>\'`${window.hacked=1}'


copy_mode, refresh = project_module._copy_mode, App._refresh
save = project_module.Project.save


def no_refresh(self: App) -> None:
    raise OSError("the folder is gone")


def no_save(*_: object) -> None:
    raise project_module.ProjectError("disk full")


def main() -> None:
    source, work = Path(sys.argv[1]), Path(sys.argv[2])
    project = Path(shutil.copytree(source, work / "project"))
    folder = project / "feed_configuration" / "scenario_parallel"
    b = folder / "b.yml"
    b.write_text(b.read_text().replace('"b"', json.dumps(HOSTILE), 1), encoding="utf-8")
    fresh = work / "fresh"
    fresh.mkdir()
    app = App()

    class Page(Frame):
        """The window's commands without a window: check.mjs reads which ones came."""

        maximized = False

        def _window_move(self) -> None: ...
        def _window_resize(self, **size: object) -> None: ...
        def _window_minimize(self) -> None: ...
        def _window_close(self) -> None: ...

        def _window_state(self) -> dict[str, bool]:
            return {"maximized": self.maximized}

        def _window_maximize(self) -> dict[str, bool]:
            self.maximized = not self.maximized
            return {"maximized": self.maximized}

    bridge = Bridge(app, Page())
    from handuflow_configurator.project import remember_folder

    remember_folder(project)

    from webview.util import load_js_files

    window = SimpleNamespace(
        uid="master", js_api_endpoint=None, text_select=True, zoomable=True, draggable=False,
        easy_drag=False, frameless=False, state={},
    )  # fmt: skip
    script, finish = load_js_files(window, "edgechromium")
    functions = json.dumps([{"func": "call", "params": ["command", "payload"]}])
    first = {"page": page(), "script": script, "finish": finish % {"functions": functions}}
    print(json.dumps(first | {"project": str(project), "fresh": str(fresh)}), flush=True)

    for line in sys.stdin:
        name, parameters, identity = json.loads(line)
        if name == "fault":  # from check.mjs, not from the page
            project_module._copy_mode = copy_mode if parameters != "note" else lambda *_: False
            project_module.Project.save = save if parameters != "save fails" else no_save
            App._refresh = refresh if parameters != "after save" else no_refresh
            print("null", flush=True)
            continue
        if name != "call":
            continue
        result = json.dumps(bridge.call(*json.loads(parameters)))
        result = result.replace("\\", "\\\\").replace("'", "\\'")
        print(json.dumps(
            f"window.pywebview._returnValuesCallbacks[\"call\"][\"{identity}\"]"
            f"({{value: '{result}'}})"
        ), flush=True)  # fmt: skip


main()
