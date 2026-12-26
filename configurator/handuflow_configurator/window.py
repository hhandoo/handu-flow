"""The window: pywebview with the browser of the system. No HTTP server is started.

Windows has WebView2 and macOS WebKit. On Linux the app brings Qt WebEngine, because the
browser libraries differ between distributions.
"""

from __future__ import annotations

import atexit
import json
import os
import sys
import threading
import time
from pathlib import Path
from typing import Any

from .__main__ import TITLE
from .app import App, page
from .frame import MIN_SIZE, Frame

# The first color of the splash screen (ui/app.css): the window has it before the page shows.
SPLASH_COLOR = "#062a22"
_USERNS_LIMIT = Path("/proc/sys/kernel/apparmor_restrict_unprivileged_userns")


class Bridge:
    """What the page can call. pywebview offers every public name, so there is just one."""

    def __init__(self, app: App, frame: Frame) -> None:
        self._app, self._frame = app, frame

    def call(self, command: str, payload: str) -> str:
        if command in Frame.COMMANDS:
            return self._frame.call(command, payload)
        return self._app.call(command, payload)


def show_message(text: str) -> None:
    if sys.platform == "win32":
        import ctypes

        ctypes.windll.user32.MessageBoxW(None, text, TITLE, 0x10)
    elif sys.stderr is not None:
        print(text, file=sys.stderr)


def windows_renderer_ready() -> bool:
    """Whether pywebview will use WebView2. Without it, it would fall back to old IE."""

    from webview.platforms import winforms

    return bool(winforms.is_chromium)


def stay_on_first_page(browser: Any) -> None:
    """Make pywebview's browser class refuse every navigation after its first.

    pywebview gives its bridge to whatever page is loaded, so a dropped file or a link must
    never replace ours. ``browser`` is ``EdgeChrome``, which registers ``on_navigation_start``
    for WebView2's NavigationStarting event and ``on_navigation_completed`` for
    NavigationCompleted. If a later pywebview has no such methods, this raises and the app
    does not start.
    """

    start, completed = browser.on_navigation_start, browser.on_navigation_completed

    def on_navigation_start(self: Any, sender: Any, args: Any) -> None:
        if getattr(self, "_first_page", None) is not None:
            args.Cancel = True
            return
        self._first_page = args.NavigationId
        start(self, sender, args)

    def on_navigation_completed(self: Any, sender: Any, args: Any) -> None:
        # A refused navigation completes too. pywebview would then set up its bridge again,
        # and the answer to a running command would be lost.
        if args.NavigationId == getattr(self, "_first_page", None):
            completed(self, sender, args)

    browser.on_navigation_start = on_navigation_start
    browser.on_navigation_completed = on_navigation_completed


def stay_on_first_page_qt(view: Any) -> None:
    """The same for Linux. ``view`` is pywebview's Qt ``BrowserView``."""

    web_page = view.WebPage
    if not callable(web_page.acceptNavigationRequest) or "createWindow" not in vars(web_page):
        raise AttributeError("pywebview's Qt page has changed")

    def accept(self: Any, url: Any, kind: Any, is_main_frame: bool) -> bool:
        first = not getattr(self, "_first_page", False)
        self._first_page = True
        return first

    web_page.acceptNavigationRequest = accept
    web_page.createWindow = lambda self, kind: None


def stay_on_first_page_cocoa(view: Any) -> None:
    """The same for macOS. ``view`` is pywebview's Cocoa ``BrowserView``."""

    import objc

    base = view.BrowserDelegate
    base.webView_decidePolicyForNavigationAction_decisionHandler_  # noqa: B018 - must exist

    class FirstPageDelegate(base):  # type: ignore[misc, valid-type]
        def webView_decidePolicyForNavigationAction_decisionHandler_(
            self, webview: Any, action: Any, handler: Any
        ) -> None:
            if getattr(self, "_first_page", False):
                handler(0)  # WKNavigationActionPolicyCancel
                return
            self._first_page = True
            objc.super(
                FirstPageDelegate, self
            ).webView_decidePolicyForNavigationAction_decisionHandler_(webview, action, handler)

    view.BrowserDelegate = FirstPageDelegate


def prepare_linux() -> None:
    """Choose the Qt that comes with the app, and a sandbox setting that can start."""

    os.environ.setdefault("QT_API", "pyside6")
    try:
        limited = _USERNS_LIMIT.read_text().strip() == "1"
    except OSError:
        limited = False
    if limited or os.geteuid() == 0:
        # Ubuntu 23.10 and later forbid the browser's sandbox to programs without a profile of
        # their own, and it never starts for root: the window would stay empty. The page is
        # part of this app, loads nothing from the network and cannot be left.
        os.environ.setdefault("QTWEBENGINE_DISABLE_SANDBOX", "1")


def lock_first_page() -> None:
    """Load the window library of this system and make it refuse other pages."""

    if sys.platform == "win32":
        from webview.platforms.edgechromium import EdgeChrome

        stay_on_first_page(EdgeChrome)
    elif sys.platform == "darwin":
        from webview.platforms.cocoa import BrowserView

        stay_on_first_page_cocoa(BrowserView)
    else:
        prepare_linux()
        from webview.platforms.qt import BrowserView

        stay_on_first_page_qt(BrowserView)


def icon_file() -> str | None:
    """Only Linux needs one: Windows shows the icon of the exe and macOS that of the app.

    pywebview gives the file to .NET's ``Icon`` on Windows, which takes no PNG: the program
    would end while it makes the window.
    """

    if not sys.platform.startswith("linux"):
        return None
    return str(Path(__file__).parent / "ui" / "logo.png")


def start_size() -> tuple[int, int]:
    """Windows and the Linux desktops fit a new window to the screen; macOS does not."""

    width, height = 1180, 800
    if sys.platform == "darwin":
        from AppKit import NSScreen

        free = NSScreen.mainScreen().visibleFrame().size
        width = max(MIN_SIZE[0], min(width, int(free.width * 0.95)))
        height = max(MIN_SIZE[1], min(height, int(free.height * 0.95)))
    return width, height


def open_window(folder: str | None, test_report: str | None = None) -> int:
    if sys.platform == "win32" and not windows_renderer_ready():
        show_message(
            "This app needs the Microsoft Edge WebView2 Runtime. Windows 11 includes it; "
            "for Windows 10 it is a free download from Microsoft."
        )
        return 2
    lock_first_page()

    import webview

    frame = Frame()

    def on_dirty(value: bool) -> None:
        frame.dirty = value

    app = App(on_dirty, folder)
    width, height = start_size()
    webview.settings["ALLOW_DOWNLOADS"] = False
    webview.settings["OPEN_EXTERNAL_LINKS_IN_BROWSER"] = False
    # ``html``, not ``url``: a local URL would make pywebview start a web server. The page
    # draws the title bar and every dialog itself.
    window = webview.create_window(
        TITLE,
        html=page(),
        js_api=Bridge(app, frame),
        width=width,
        height=height,
        min_size=MIN_SIZE,
        text_select=True,
        zoomable=True,
        frameless=True,
        easy_drag=False,
        background_color=SPLASH_COLOR,
    )
    frame.attach(window)
    options: dict[str, Any] = {
        "http_server": False, "private_mode": True, "debug": False, "icon": icon_file(),
    }  # fmt: skip
    if sys.platform.startswith("linux"):
        options["gui"] = "qt"
    if test_report is None:
        webview.start(**options)
        return _end(app, 0)
    result: dict[str, Any] = {"ok": False, "error": "the window closed too early"}
    target = Path(test_report)
    write_report(target, result)
    if sys.platform == "win32":
        report_crash(target, result)
    webview.start(_test_window, (window, frame, result, target), **options)
    write_report(target, result)
    return _end(app, 0 if result["ok"] else 1)


def write_report(target: Path, result: dict[str, Any]) -> None:
    target.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")


def report_crash(target: Path, result: dict[str, Any]) -> None:
    """An error in .NET's own threads ends the program at once and names no reason."""

    from System import AppDomain

    def on_error(sender: Any, args: Any) -> None:
        write_report(target, result | {"ok": False, "error": f"crash: {args.ExceptionObject}"})

    AppDomain.CurrentDomain.UnhandledException += on_error


def _end(app: App, code: int) -> int:
    """After the window has closed: end the program, also when pywebview cannot.

    pywebview hands each answer to the page in a thread of its own. When the window closes
    before the page took the answer, that thread waits for ever and Python with it.
    """

    app.finish()
    waiting = [t for t in threading.enumerate() if t is not threading.main_thread()]
    limit = time.monotonic() + 1
    for thread in waiting:
        if not thread.daemon:
            thread.join(max(0.0, limit - time.monotonic()))
    if any(thread.is_alive() and not thread.daemon for thread in waiting):
        atexit._run_exitfuncs()
        for stream in (sys.stdout, sys.stderr):
            if stream is not None:
                stream.flush()
        os._exit(code)
    return code


_STATE = """JSON.stringify({
  ready: Boolean(document.querySelector('.workspace')) && !document.getElementById('splash'),
  text: document.body.innerText.slice(0, 200),
  marked: window.hf_test === 1, bridge: typeof window.pywebview.api.call})"""


def _test_window(window: Any, frame: Frame, result: dict[str, Any], report: Path) -> None:
    """Runs beside the real window: is the page shown, does Python answer, does it stay?"""

    # A browser that never answers must not hang the check.
    def give_up() -> None:
        late = "the window did not close" if result["ok"] else "no answer from the window"
        write_report(report, result | {"ok": False, "error": late})
        os._exit(3)

    timer = threading.Timer(90, give_up)
    timer.daemon = True
    timer.start()
    try:

        def state() -> dict[str, Any]:
            found: dict[str, Any] = json.loads(window.evaluate_js(_STATE))
            return found

        for _ in range(100):
            # Shown only after Python has answered the page's first command.
            if (shown := state())["ready"]:
                break
            time.sleep(0.2)
        else:
            raise AssertionError(f"the page did not start: {shown['text']}")
        result["text"] = shown["text"]
        window.evaluate_js("window.hf_test = 1; 0")
        # Not about:blank: browsers do not ask about it, and it is empty.
        for target in ("data:text/html,left", "https://example.invalid/"):
            window.evaluate_js(
                f"(() => {{ const a = document.createElement('a'); a.href = {json.dumps(target)};"
                " document.body.append(a); a.click(); a.remove(); return 0; })()"
            )
            time.sleep(0.5)
            window.evaluate_js(f"location.href = {json.dumps(target)}; 0")
            time.sleep(1)
            after = state()
            if not (after["marked"] and after["ready"] and after["bridge"] == "function"):
                raise AssertionError(f"the window left its page for {target}")
        size = "JSON.stringify([innerWidth, innerHeight])"
        before = window.evaluate_js(size)
        for maximized in (True, False):
            asked = frame.call("window_maximize", "null")
            if json.loads(asked) != {"ok": True, "result": {"maximized": maximized}}:
                raise AssertionError(f"maximize: {asked}")
            time.sleep(1)
            result["maximized" if maximized else "restored"] = window.evaluate_js(size)
        result["size"] = before
        if result["restored"] != before or result["maximized"] == before:
            raise AssertionError("maximize and restore did not change the size back and forth")
        # By the desktop and not by the page's button: the page must notice.
        frame._on_window_thread(frame._toggle)
        time.sleep(1)
        marked = window.evaluate_js("document.body.classList.contains('maximized')")
        frame._on_window_thread(frame._toggle)
        time.sleep(1)
        if (marked, window.evaluate_js("document.body.classList.contains('maximized')")) != (
            True,
            False,
        ):
            raise AssertionError("the page did not notice that the window was maximized")
        result["mouse"] = _try_mouse(frame)
        # Closing with unsaved changes: the page must ask, in its own dialog.
        frame.dirty = True
        window.evaluate_js("dirty = true; 0")
        if frame.on_closing() is not False:
            raise AssertionError("the window would close with unsaved changes")
        time.sleep(1)
        if not window.evaluate_js("document.getElementById('leave').open"):
            raise AssertionError("the page did not ask about unsaved changes")
        window.evaluate_js("dirty = false; document.getElementById('leave').close(); 0")
        frame.dirty = False
        result.update(ok=True, error=None)
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
        window.destroy()
        return
    # As a user closes it. When that fails, the timer ends the program with an error.
    window.run_js("document.getElementById('window-close').click()")


def _try_mouse(frame: Frame) -> dict[str, Any] | None:
    """Windows and macOS: move the window by its title bar and size it at a corner, with the
    real mouse. Only told, not judged: a computer may forbid programs to use the mouse."""

    if sys.platform.startswith("linux"):
        return None  # needs a window manager, which the check's screen does not have
    if sys.platform == "win32":
        import ctypes

        user32 = ctypes.WinDLL("user32")  # type: ignore[attr-defined,unused-ignore]

        def mouse(kind: str, x: float, y: float) -> None:
            user32.SetCursorPos(round(x), round(y))
            user32.mouse_event({"down": 2, "drag": 1, "up": 4}[kind], 0, 0, 0, 0)
    else:
        import Quartz

        def mouse(kind: str, x: float, y: float) -> None:
            event = {"down": 1, "drag": 6, "up": 2}[kind]
            Quartz.CGEventPost(0, Quartz.CGEventCreateMouseEvent(None, event, (x, y), 0))

    def measure() -> list[float]:
        """Left, top, width and height, from the system: WebKit tells the page a wrong place."""

        native = frame.window.native
        if sys.platform == "win32":
            at = native.Bounds
            return [at.X, at.Y, at.Width, at.Height]
        from AppKit import NSScreen

        # Counted from the bottom of the first screen; the mouse counts from its top.
        at, first = native.frame(), NSScreen.screens()[0].frame()
        top = first.size.height - at.origin.y - at.size.height
        return [at.origin.x, top, at.size.width, at.size.height]

    def place() -> list[float]:
        found: list[float] = frame._on_window_thread(measure)
        return found

    def drag(x: float, y: float) -> list[float]:
        mouse("down", x, y)
        for step in range(1, 7):
            time.sleep(0.1)
            mouse("drag", x + 10 * step, y + 5 * step)
        time.sleep(0.2)
        mouse("up", x + 60, y + 30)
        time.sleep(0.7)
        return place()

    try:
        start = place()
        moved = drag(start[0] + start[2] / 2, start[1] + 18)
        # This corner is on the screen, however small that is.
        sized = drag(moved[0] + 2, moved[1] + 2)
        return {"start": start, "moved": moved, "sized": sized}
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}
