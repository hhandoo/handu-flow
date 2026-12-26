"""Write the load report: one HTML page and the same facts as JSON."""

from __future__ import annotations

import base64
import hashlib
import html
import json
import math
import re
from importlib.resources import files
from typing import TYPE_CHECKING, Any, cast

from ..platform.storage import StoragePath
from .recorder import RunRecorder

if TYPE_CHECKING:
    from ..orchestrator.run_result import RunResult

HTML_NAME = "load_report.html"
JSON_NAME = "load_report.json"


def write_report(
    recorder: RunRecorder, result: RunResult | None, error: BaseException | None = None
) -> str | None:
    """Write ``<outbound>/<YYYY-MM-DD>/<run_id>/load_report.html`` (and ``.json``).

    Returns the location of the page, or None when the report is off or could not be
    written. Never raises: the loads are done, and a full disk or a read-only project
    folder must not turn a good run into a failed one, or hide the error of a bad one.
    """

    context = recorder.context
    logger = context.logging.logger
    try:
        if not context.outbound.enabled:
            return None
        report = _json_safe(recorder.build(result, error))
        directory = StoragePath(
            f"{context.storage_path.uri.rstrip('/')}/{context.outbound.directory_name}/"
            f"{recorder.started_at:%Y-%m-%d}/{context.run_id}"
        )
        storage = context.storage_manager.provider
        if not storage.exists(directory):
            storage.create_directory(directory, parents=True)
        page = StoragePath(f"{directory.uri}/{HTML_NAME}")
        data = json.dumps(report, indent=2, ensure_ascii=False).encode("utf-8", "replace")
        storage.write_safe(StoragePath(f"{directory.uri}/{JSON_NAME}"), data)
        storage.write_safe(page, render_html(report).encode("utf-8"))
    except Exception as problem:  # noqa: BLE001 - see the docstring
        logger.warning(
            "The load report could not be written (%s: %s). The result of the run is not affected.",
            type(problem).__name__,
            problem,
        )
        return None
    logger.info("Load report: %s", page.uri)
    return page.uri


def _json_safe(value: Any) -> Any:
    """``value`` with every NaN and infinity as text (a range bound may be ``.inf``).

    JSON has no such numbers: Python would write them bare, and neither the page's script
    nor another JSON reader could then open the report.
    """

    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, dict):
        return {key: _json_safe(item) for key, item in cast(dict[str, Any], value).items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in cast(list[Any], value)]
    return value


def render_html(report: dict[str, Any]) -> str:
    """Return the report as one page that loads nothing from anywhere else.

    The facts are embedded as JSON with every ``<`` escaped, and the script only ever sets
    text, so a table name or an error message cannot become markup. The page's content
    security policy allows just its own style and script, and no network request.
    """

    style, script = _asset("report.css").decode("utf-8"), _asset("report.js").decode("utf-8")
    run = report["run"]
    values = {
        "title": html.escape(f"{run['system_name']} load report, {run['started_at'][:10]}"),
        "style": style,
        "script": script,
        "style_hash": _hash(style),
        "script_hash": _hash(script),
        "logo": _image("logo.png"),
        "favicon": _image("favicon.png"),
        "data": json.dumps(report, ensure_ascii=True).replace("<", "\\u003c"),
    }
    # One pass, so that a "{{...}}" inside the data is never replaced.
    template = _asset("report.html").decode("utf-8")
    return re.sub(r"\{\{(\w+)\}\}", lambda match: values[match.group(1)], template)


def _asset(name: str) -> bytes:
    return files(__package__).joinpath("assets", name).read_bytes()


def _image(name: str) -> str:
    return "data:image/png;base64," + base64.b64encode(_asset(name)).decode("ascii")


def _hash(text: str) -> str:
    digest = hashlib.sha256(text.encode("utf-8")).digest()
    return f"'sha256-{base64.b64encode(digest).decode('ascii')}'"
