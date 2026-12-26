"""The window without a system frame: the folder dialog, closing, and the first-page lock."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from conftest import REPOSITORY

from handuflow_configurator import window as window_module
from handuflow_configurator.app import App, page
from handuflow_configurator.frame import EDGES, HIT, MIN_SIZE, Frame

UI = REPOSITORY / "configurator" / "handuflow_configurator" / "ui"


def send(app: App, command: str, **arguments: Any) -> Any:
    return json.loads(app.call(command, json.dumps(arguments)))


# Folder dialog


def test_browsing_shows_folders_only(tmp_path: Path) -> None:
    for name in ("b", "A", ".hidden", "$RECYCLE.BIN"):
        (tmp_path / name).mkdir()
    (tmp_path / "file.txt").write_text("x")
    found = send(App(), "browse", path=str(tmp_path))["result"]
    assert [entry["name"] for entry in found["folders"]] == ["A", "b"]
    assert found["folders"][0]["path"] == str(tmp_path / "A")
    assert found["parent"] == str(tmp_path.parent) and not found["project"]
    assert found["places"][0] == {"name": "Home", "path": str(Path.home())}


def test_browsing_starts_beside_the_open_project(example: Path) -> None:
    app = App(folder=str(example))
    assert send(app, "browse")["result"]["path"] == str(Path.home())
    send(app, "start")
    assert send(app, "browse")["result"]["path"] == str(example.parent)
    assert send(app, "browse", path=str(example))["result"]["project"]


def test_the_top_has_no_parent() -> None:
    top = Path(Path.home().anchor)
    assert send(App(), "browse", path=str(top))["result"]["parent"] is None


@pytest.mark.parametrize("path", ["", "relative", "../x", "\0"])
def test_a_path_must_be_whole_and_exist(path: str, tmp_path: Path) -> None:
    for command in ("browse", "open_folder", "create_project"):
        assert not send(App(), command, path=path)["ok"]
        assert not send(App(), command, path=str(tmp_path / "missing"))["ok"]


def test_a_new_folder_is_one_folder(tmp_path: Path) -> None:
    app = App()
    made = send(app, "make_folder", parent=str(tmp_path), name=" new ")["result"]
    assert made["path"] == str(tmp_path / "new") and made["folders"] == []
    for name in ("new", "", "..", "a/b", "a\\b", "c:"):
        assert not send(app, "make_folder", parent=str(tmp_path), name=name)["ok"], name
    assert [entry.name for entry in tmp_path.iterdir()] == ["new"]


@pytest.mark.skipif(sys.platform == "win32" or os.geteuid() == 0, reason="needs file permissions")
def test_a_closed_folder_says_so(tmp_path: Path) -> None:
    closed = tmp_path / "closed"
    closed.mkdir(mode=0)
    try:
        assert "Permission denied" in send(App(), "browse", path=str(closed))["message"]
    finally:
        closed.chmod(0o700)


# Closing


class FakeWindow:
    def __init__(self) -> None:
        self.scripts: list[str] = []
        self.destroyed = False

    def evaluate_js(self, script: str) -> None:
        self.scripts.append(script)

    def destroy(self) -> None:
        self.destroyed = True


def closing(dirty: bool) -> tuple[Frame, FakeWindow]:
    frame, window = Frame(), FakeWindow()
    frame.window, frame.dirty = window, dirty
    return frame, window


def test_without_changes_the_window_just_closes() -> None:
    frame, window = closing(dirty=False)
    assert frame.on_closing() is None and window.scripts == []


def test_unsaved_changes_are_asked_about_in_the_page() -> None:
    frame, window = closing(dirty=True)
    assert frame.on_closing() is False
    for _ in range(100):
        if window.scripts:
            break
        time.sleep(0.01)
    assert window.scripts == ["askClose(); 0"]
    frame.call("window_asked", "null")
    assert frame.on_closing() is False, "it asks every time"
    frame.call("window_asked", "null")
    frame.call("window_close", "null")
    assert window.destroyed and frame.on_closing() is None


def test_a_page_that_hangs_cannot_lock_the_user_in(monkeypatch: pytest.MonkeyPatch) -> None:
    frame, _ = closing(dirty=True)
    now = [100.0]
    monkeypatch.setattr("handuflow_configurator.frame.time.monotonic", lambda: now[0])
    assert frame.on_closing() is False
    now[0] += 1
    assert frame.on_closing() is False, "busy for a moment: Alt+F4 pressed twice loses nothing"
    now[0] += 10
    assert frame.on_closing() is None


def test_the_bridge_sends_each_command_to_its_place() -> None:
    frame, window = closing(dirty=False)
    bridge = window_module.Bridge(App(), frame)
    assert not set(Frame.COMMANDS) & set(App.COMMANDS)
    assert json.loads(bridge.call("window_close", "null"))["ok"] and window.destroyed
    assert json.loads(bridge.call("browse", "{}"))["ok"]
    assert [n for n in dir(bridge) if not n.startswith("_")] == ["call"]
    wrong = json.loads(bridge.call("window_resize", json.dumps({"edge": "middle"})))
    assert not wrong["ok"] and "Unknown edge" in wrong["message"]


def test_only_linux_gets_a_picture_file_as_icon(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "platform", "linux")
    assert Path(window_module.icon_file() or "").is_file()
    for system in ("win32", "darwin"):
        monkeypatch.setattr(sys, "platform", system)
        assert window_module.icon_file() is None


@pytest.mark.skipif(sys.platform != "win32", reason=".NET is only used on Windows")
def test_why_windows_gets_no_picture_file() -> None:
    """Up to 0.1.0 it did, so that app ended at once, and no test opened its window."""

    from webview.platforms import winforms

    with pytest.raises(Exception, match=r"(?i)icon|picture"):
        winforms.Icon(str(UI / "logo.png"))


def test_maximize_on_macos_sets_the_size_itself(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "platform", "darwin")
    area = ((0.0, 0.0), (1024.0, 740.0))

    class Native:
        place: Any = ((20.0, 10.0), (972.0, 703.0))

        def frame(self) -> Any:
            return self.place

        def screen(self) -> Any:
            return SimpleNamespace(visibleFrame=lambda: area)

        def setFrame_display_(self, place: Any, display: bool) -> None:
            self.place = place

    monkeypatch.setitem(sys.modules, "AppKit", SimpleNamespace(NSScreen=None))
    frame, native = Frame(), Native()
    first = native.place
    frame.window = SimpleNamespace(native=native)
    assert not frame._is_maximized()
    assert frame._toggle() is True and frame._is_maximized() and native.place == area
    assert frame._toggle() is False and not frame._is_maximized() and native.place == first
    # The desktop filled the screen, so there is no size to go back to.
    other = Frame()
    other.window, native.place = frame.window, area
    assert other._toggle() is False and not other._is_maximized()


@pytest.mark.parametrize(
    ("screen", "size"),
    [((1920, 1055), (1180, 800)), ((1024, 740), (972, 703)), ((640, 400), MIN_SIZE)],
)
def test_the_window_starts_no_larger_than_a_mac_screen(
    monkeypatch: pytest.MonkeyPatch, screen: tuple[int, int], size: tuple[int, int]
) -> None:
    free = SimpleNamespace(size=SimpleNamespace(width=screen[0], height=screen[1]))
    main = SimpleNamespace(visibleFrame=lambda: free)
    kit = SimpleNamespace(NSScreen=SimpleNamespace(mainScreen=lambda: main))
    monkeypatch.setitem(sys.modules, "AppKit", kit)
    monkeypatch.setattr(sys, "platform", "darwin")
    assert window_module.start_size() == size
    monkeypatch.setattr(sys, "platform", "win32")
    assert window_module.start_size() == (1180, 800)


def test_every_edge_has_its_part_of_the_frame() -> None:
    """Windows' numbers: https://learn.microsoft.com/windows/win32/inputdev/wm-nchittest"""

    assert set(HIT) == {*EDGES, "move"} and sorted(HIT.values()) == [2, *range(10, 18)]


def test_the_program_ends_although_an_answer_never_arrives() -> None:
    """pywebview's thread waits for ever when the window closes under a running command."""

    code = (
        "import threading, atexit\n"
        "from handuflow_configurator import window\n"
        "from handuflow_configurator.app import App\n"
        "atexit.register(print, 'cleaned')\n"
        "threading.Thread(target=threading.Event().wait).start()\n"
        "window._end(App(), 7)\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True, text=True, timeout=30,
        env=os.environ | {"PYTHONPATH": os.pathsep.join(sys.path)},
    )  # fmt: skip
    assert (done.returncode, done.stdout.strip()) == (7, "cleaned"), done.stderr


# No system elements


def test_the_page_uses_no_element_the_system_draws() -> None:
    code = (UI / "app.js").read_text(encoding="utf-8")
    for tag in ("select", "datalist", "option"):
        assert f'h("{tag}"' not in code, tag
    assert not re.search(r"\b(alert|confirm|prompt)\(|showModal|title: [a-z]+\.", code)
    assert '"contextmenu"' in code
    python = "".join(p.read_text(encoding="utf-8") for p in UI.parent.glob("*.py"))
    assert "create_file_dialog" not in python and "confirm_close" not in python
    assert "frameless=True" in python


def test_the_window_has_the_color_of_the_splash_screen() -> None:
    assert window_module.SPLASH_COLOR in (UI / "app.css").read_text(encoding="utf-8")
    assert 'id="splash"' in page()


# The first-page lock


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Qt is only used on Linux")
def test_the_lock_fits_pywebviews_qt_page() -> None:
    pytest.importorskip("PySide6.QtWebEngineWidgets")
    window_module.lock_first_page()
    from webview.platforms.qt import BrowserView

    one, other = SimpleNamespace(), SimpleNamespace()
    accept = BrowserView.WebPage.acceptNavigationRequest
    assert [accept(one, None, None, True) for _ in range(3)] == [True, False, False]
    assert accept(other, None, None, True)
    assert BrowserView.WebPage.createWindow(one, None) is None
    with pytest.raises(AttributeError):
        window_module.stay_on_first_page_qt(SimpleNamespace(WebPage=object))


@pytest.mark.skipif(sys.platform != "darwin", reason="WebKit is only used on macOS")
def test_the_lock_fits_pywebviews_cocoa_delegate() -> None:
    window_module.lock_first_page()
    from webview.platforms.cocoa import BrowserView

    delegate = BrowserView.BrowserDelegate.alloc().init()
    delegate._first_page = True
    answers: list[int] = []
    delegate.webView_decidePolicyForNavigationAction_decisionHandler_(None, None, answers.append)
    assert answers == [0]


@pytest.mark.parametrize(
    ("limit", "root", "off"),
    [("1", False, True), ("0", False, False), (None, False, False), ("0", True, True)],
)
def test_the_browser_sandbox_is_only_off_where_it_cannot_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, limit: str | None, root: bool, off: bool
) -> None:
    setting = tmp_path / "limit"
    if limit is not None:
        setting.write_text(f"{limit}\n")
    monkeypatch.setattr(window_module, "_USERNS_LIMIT", setting)
    monkeypatch.setattr(os, "geteuid", lambda: 0 if root else 1000, raising=False)
    monkeypatch.delenv("QTWEBENGINE_DISABLE_SANDBOX", raising=False)
    monkeypatch.setenv("QT_API", "pyside6")
    window_module.prepare_linux()
    assert ("QTWEBENGINE_DISABLE_SANDBOX" in os.environ) == off
    os.environ.pop("QTWEBENGINE_DISABLE_SANDBOX", None)
