"""The window without the system's frame: the page draws the title bar and asks for the rest.

pywebview can move and resize a window, but not begin a move the way Wayland requires, and
its "maximize" covers the taskbar or the menu bar. Those parts are done here per system.
"""

from __future__ import annotations

import json
import sys
import threading
import time
from collections.abc import Callable
from typing import Any

from .project import ProjectError

MIN_SIZE = (720, 520)
EDGES = ("n", "s", "e", "w", "ne", "nw", "se", "sw")
# Windows' names for the parts of a window (WM_NCHITTEST).
HIT = {
    "move": 2, "w": 10, "e": 11, "n": 12, "nw": 13, "ne": 14, "s": 15, "sw": 16, "se": 17,
}  # fmt: skip
HANGS_AFTER = 5.0  # seconds without an answer to the question about unsaved changes


class Frame:
    """The commands of the title bar and the edges, and closing with unsaved changes."""

    COMMANDS = (
        "window_move", "window_resize", "window_minimize", "window_maximize", "window_close",
        "window_asked", "window_state",
    )  # fmt: skip

    def __init__(self) -> None:
        self.window: Any = None
        self.dirty = False
        self._may_close = False
        self._asked_at: float | None = None  # a request the page has not reacted to yet
        self._invoker: Any = None
        self._before: Any = None  # macOS: the place and size before maximizing

    def attach(self, window: Any) -> None:
        self.window = window
        window.events.closing += self.on_closing

    def call(self, command: str, payload: str) -> str:
        try:
            result = getattr(self, f"_{command}")(**(json.loads(payload) or {}))
            return json.dumps({"ok": True, "result": result})
        except Exception as exc:
            return json.dumps({"ok": False, "code": "window", "message": str(exc)})

    # Closing

    def on_closing(self) -> bool | None:
        """The system wants to close the window (Alt+F4, taskbar). False: not now.

        The page asks its own question. If it has not reacted for some seconds, it hangs, and
        the window closes: nobody may be locked in. A page that is only busy, for example
        when Alt+F4 is pressed twice, still gets to ask.
        """

        if self._may_close or not self.dirty:
            return None
        if self._asked_at is not None:
            return None if time.monotonic() - self._asked_at > HANGS_AFTER else False
        self._asked_at = time.monotonic()
        # Not here: this is the thread of the window, and the page's answer needs it.
        threading.Thread(target=self._ask, daemon=True).start()
        return False

    def _ask(self) -> None:
        self.window.evaluate_js("askClose(); 0")

    def _window_asked(self) -> None:
        self._asked_at = None

    def _window_close(self) -> None:
        self._may_close = True
        self.window.destroy()

    # Moving and sizing

    def _on_window_thread(self, work: Callable[[], Any], wait: bool = True) -> Any:
        """Run ``work`` where the system allows changes to the window, and wait for it."""

        done = threading.Event()
        answer: list[Any] = [None, None]

        def run() -> None:
            try:
                answer[0] = work()
            except Exception as exc:
                answer[1] = exc
            finally:
                done.set()

        native = self.window.native
        if sys.platform == "win32":
            from System import Action

            native.BeginInvoke(Action(run))
        elif sys.platform == "darwin":
            from PyObjCTools import AppHelper

            AppHelper.callAfter(run)
        else:
            self._qt_invoker().emit(run)
        if not wait:  # it may last as long as the mouse button is held
            return None
        if not done.wait(10):
            raise ProjectError("The window does not answer.")
        if answer[1] is not None:
            raise answer[1]
        return answer[0]

    def _qt_invoker(self) -> Any:
        if self._invoker is None:
            from qtpy import QtCore, QtWidgets

            class Invoker(QtCore.QObject):
                wanted = QtCore.Signal(object)

                @QtCore.Slot(object)
                def run(self, work: Callable[[], None]) -> None:
                    work()

            invoker = Invoker()
            invoker.moveToThread(QtWidgets.QApplication.instance().thread())
            invoker.wanted.connect(invoker.run, QtCore.Qt.ConnectionType.QueuedConnection)
            self._invoker = invoker
        return self._invoker.wanted

    def _window_move(self) -> None:
        """The mouse button is down on the title bar: the system moves the window from here on.

        Not pywebview's own way of moving, which sets the position from the page. It moves a
        maximized window on Windows without restoring it, is wrong when the page is zoomed,
        and on macOS when the window opened on a second display.
        """

        native = self.window.native
        if sys.platform == "win32":
            self._on_window_thread(lambda: _windows_drag(native, HIT["move"]), wait=False)
        elif sys.platform == "darwin":
            self._on_window_thread(lambda: _macos_drag(native), wait=False)
        else:
            self._on_window_thread(lambda: native.windowHandle().startSystemMove())

    def _window_resize(self, edge: str) -> None:
        """The same for an edge. macOS sizes a window at its edges without help."""

        if edge not in EDGES:
            raise ProjectError(f"Unknown edge: {edge}")
        native = self.window.native
        if sys.platform == "win32":
            self._on_window_thread(lambda: _windows_drag(native, HIT[edge]), wait=False)
        elif sys.platform.startswith("linux"):
            from qtpy.QtCore import Qt

            sides = {
                "n": Qt.Edge.TopEdge, "s": Qt.Edge.BottomEdge,
                "e": Qt.Edge.RightEdge, "w": Qt.Edge.LeftEdge,
            }  # fmt: skip
            edges = sides[edge[0]]
            for letter in edge[1:]:
                edges = edges | sides[letter]
            self._on_window_thread(lambda: native.windowHandle().startSystemResize(edges))

    def _window_minimize(self) -> None:
        if sys.platform == "darwin":
            self._on_window_thread(lambda: self.window.native.miniaturize_(None))
        else:
            self.window.minimize()

    def _window_maximize(self) -> dict[str, bool]:
        """Fill the free part of the screen, or go back to the size before."""

        return {"maximized": bool(self._on_window_thread(self._toggle))}

    def _window_state(self) -> dict[str, bool]:
        """The desktop can maximize and restore the window as well, so the page asks."""

        return {"maximized": bool(self._on_window_thread(self._is_maximized))}

    def _is_maximized(self) -> bool:
        native = self.window.native
        if sys.platform == "win32":
            from System.Windows.Forms import FormWindowState

            return bool(native.WindowState == FormWindowState.Maximized)
        if sys.platform == "darwin":
            return _same_place(native.frame(), _macos_screen(native).visibleFrame())
        return bool(native.isMaximized())

    def _toggle(self) -> bool:
        native = self.window.native
        if sys.platform == "win32":
            from System.Drawing import Rectangle
            from System.Windows.Forms import FormWindowState, Screen

            if native.WindowState == FormWindowState.Maximized:
                native.WindowState = FormWindowState.Normal
                return False
            # A window without a frame would cover the taskbar.
            screen = Screen.FromControl(native)
            area, whole = screen.WorkingArea, screen.Bounds
            native.MaximizedBounds = Rectangle(
                area.X - whole.X, area.Y - whole.Y, area.Width, area.Height
            )
            native.WindowState = FormWindowState.Maximized
            return True
        if sys.platform == "darwin":
            # Not zoom_: macOS then decides itself what counts as maximized, and gives a window
            # that is nearly as large as the screen its old size instead.
            area = _macos_screen(native).visibleFrame()
            if _same_place(native.frame(), area):
                native.setFrame_display_(self._before or _smaller(area), True)
                return False
            self._before = native.frame()
            native.setFrame_display_(area, True)
            return True
        if native.isMaximized():
            native.showNormal()
            return False
        native.showMaximized()
        return True


def _macos_screen(native: Any) -> Any:
    from AppKit import NSScreen

    return native.screen() or NSScreen.mainScreen()


def _parts(rectangle: Any) -> tuple[float, float, float, float]:
    (x, y), (width, height) = rectangle
    return x, y, width, height


def _same_place(one: Any, other: Any) -> bool:
    pairs = zip(_parts(one), _parts(other), strict=True)
    return all(abs(a - b) <= 2 for a, b in pairs)


def _smaller(area: Any) -> tuple[tuple[float, float], tuple[float, float]]:
    x, y, width, height = _parts(area)
    return (x + width * 0.05, y + height * 0.05), (width * 0.9, height * 0.9)


def _windows_drag(native: Any, part: int) -> None:
    """Tell Windows that the mouse was pressed on ``part`` of the window's own frame."""

    import ctypes

    from System.Drawing import Point
    from System.Windows.Forms import Control, FormWindowState

    user32 = ctypes.WinDLL("user32")  # type: ignore[attr-defined,unused-ignore]
    # The real state: the press went to the browser, which is another process.
    button = 2 if user32.GetSystemMetrics(23) else 1  # left and right may be swapped
    if not user32.GetAsyncKeyState(button) & 0x8000:
        return  # released meanwhile: the window would stick to the pointer
    at = Control.MousePosition
    if part == HIT["move"] and native.WindowState == FormWindowState.Maximized:
        # As with every window: it gets its size back and stays under the pointer.
        before = native.Bounds
        share = (at.X - before.X) / max(1, before.Width)
        native.WindowState = FormWindowState.Normal
        native.Location = Point(round(at.X - share * native.Width), before.Y)
    user32.PostMessageW.argtypes = (
        ctypes.c_void_p, ctypes.c_uint, ctypes.c_size_t, ctypes.c_ssize_t,
    )  # fmt: skip
    user32.ReleaseCapture()
    place = (at.Y & 0xFFFF) << 16 | (at.X & 0xFFFF)
    user32.PostMessageW(native.Handle.ToInt64(), 0x00A1, part, place)  # WM_NCLBUTTONDOWN


def _macos_drag(native: Any) -> None:
    from AppKit import NSEvent
    from Foundation import NSProcessInfo

    if not NSEvent.pressedMouseButtons() & 1:
        return
    make = NSEvent.mouseEventWithType_location_modifierFlags_timestamp_windowNumber_context_eventNumber_clickCount_pressure_  # noqa: E501
    native.performWindowDragWithEvent_(
        make(1, native.mouseLocationOutsideOfEventStream(), 0,
             NSProcessInfo.processInfo().systemUptime(), native.windowNumber(), None, 0, 1, 1.0)
    )  # fmt: skip
