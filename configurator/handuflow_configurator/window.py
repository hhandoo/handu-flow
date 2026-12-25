"""The window: pywebview with the system's WebView2. No HTTP server is started."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

from .__main__ import TITLE
from .app import App, page


class Bridge:
    """What the page can call. pywebview offers every public name, so there is just one."""

    def __init__(self, app: App) -> None:
        self._app = app

    def call(self, command: str, payload: str) -> str:
        return self._app.call(command, payload)


def _message(text: str) -> None:
    if sys.platform == "win32":
        import ctypes

        ctypes.windll.user32.MessageBoxW(None, text, TITLE, 0x10)
    else:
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


def open_window(folder: str | None) -> int:
    import webview

    if sys.platform == "win32" and not windows_renderer_ready():
        _message(
            "This app needs the Microsoft Edge WebView2 Runtime. Windows 11 includes it; "
            "for Windows 10 it is a free download from Microsoft."
        )
        return 2
    if sys.platform == "win32":
        from webview.platforms.edgechromium import EdgeChrome

        stay_on_first_page(EdgeChrome)

    window: Any = None

    def pick_folder() -> str | None:
        chosen = window.create_file_dialog(webview.FileDialog.FOLDER)
        return chosen[0] if chosen else None

    def on_dirty(value: bool) -> None:
        window.confirm_close = value

    app = App(pick_folder, on_dirty, folder)
    webview.settings["ALLOW_DOWNLOADS"] = False
    webview.settings["OPEN_EXTERNAL_LINKS_IN_BROWSER"] = False
    # ``html``, not ``url``: a local URL would make pywebview start a web server.
    window = webview.create_window(
        TITLE,
        html=page(),
        js_api=Bridge(app),
        width=1180,
        height=800,
        min_size=(720, 520),
        text_select=True,
        zoomable=True,
        localization={
            "global.quitConfirmation": "Your changes are not saved. Close without saving?"
        },
    )
    # Windows shows the icon of the exe; the others need the file.
    icon = str(Path(__file__).parent / "ui" / "logo.png")
    webview.start(http_server=False, private_mode=True, debug=False, icon=icon)
    return 0
