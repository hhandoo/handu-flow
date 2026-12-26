"""Read the feed files for the load report.

A run can stop at validation because a feed file is wrong, and its report must still show
the feeds. So nothing here raises for a wrong value: it is left out. Only single values are
turned into text, because the text of nested YAML aliases can be enormous.
"""

from __future__ import annotations

import datetime
from typing import Any

import yaml

from ..dataclasses.address import normalize_catalog, normalize_namespace, table_identity
from ..platform.configurator.dataclasses.context import ConfigurationContext

MAX_TEXT = 4000
_SCALARS = (str, int, float, bool, datetime.date)


def shorten(value: str) -> str:
    """Limit a text of any length to what a report can show."""

    if len(value) <= MAX_TEXT:
        return value
    return f"{value[:MAX_TEXT]}… [{len(value) - MAX_TEXT} more characters are in the run log]"


def read_feeds(context: ConfigurationContext, current_catalog: str) -> list[dict[str, Any]]:
    """Return one description per feed file, with its wave and the feeds it depends on."""

    root = context.storage_path.uri.rstrip("/") + "/"
    feeds = [
        {
            "key": f"f{number}",
            **_describe(_document(context, path), path.uri.removeprefix(root), current_catalog),
        }
        for number, path in enumerate(context.list_of_feed_ymls)
    ]
    by_id = {feed["id"]: feed for feed in feeds}
    writers = {
        feed["target"]["identity"]: feed["id"] for feed in feeds if feed["target"]["identity"]
    }
    waves = _waves({name: feed["depends_on"] for name, feed in by_id.items()})
    for feed in feeds:
        feed["wave"] = waves[feed["id"]]
        # The pipes of the diagram: the source table is written earlier in the same run.
        writer = writers.get(feed["source"]["identity"])
        upstream = _ancestors(feed["id"], by_id)
        feed["data_from"] = writer if writer in upstream and writer != feed["id"] else None
    for feed in feeds:
        del feed["source"]["identity"], feed["target"]["identity"]
    return feeds


def _waves(depends_on: dict[str, list[str]]) -> dict[str, int]:
    """The wave of each feed, as LoadPlanner numbers them; feeds in a cycle come last."""

    waves: dict[str, int] = {}
    waiting = {name: {d for d in deps if d in depends_on} for name, deps in depends_on.items()}
    wave = 0
    while waiting:
        ready = [name for name, deps in waiting.items() if deps <= waves.keys()]
        for name in ready or list(waiting):
            waves[name] = wave
            del waiting[name]
        wave += 1
    return waves


def _ancestors(name: str, by_id: dict[str, dict[str, Any]]) -> set[str]:
    found: set[str] = set()
    stack = [name]
    while stack:
        for parent in by_id[stack.pop()]["depends_on"]:
            if parent in by_id and parent not in found:
                found.add(parent)
                stack.append(parent)
    return found


def _document(context: ConfigurationContext, path: Any) -> dict[str, Any]:
    try:
        document = yaml.safe_load(context.read_feed_file(path).decode("utf-8"))
    except Exception:  # noqa: BLE001 - validation reports it; the report shows the file name
        return {}
    return document if isinstance(document, dict) else {}


def _describe(document: dict[str, Any], file: str, current_catalog: str) -> dict[str, Any]:
    meta = _mapping(document.get("feed_meta"))
    specs = _mapping(document.get("feed_specs"))
    optimize = _mapping(specs.get("optimize_command"))
    selection = _mapping(specs.get("custom_selection"))
    schema = _mapping(specs.get("enforce_schema"))
    fields = schema.get("fields")
    primary = _text(specs.get("primary_key"))
    return {
        "id": _text(meta.get("unique_identifier")) or file,
        "file": file,
        "pipeline": _text(meta.get("pipeline")),
        "depends_on": list(dict.fromkeys(_texts(meta.get("depends_on")))),
        "load_type": _text(_mapping(document.get("load_details")).get("type")),
        "source": _address(document.get("source"), current_catalog),
        "target": _address(document.get("target"), current_catalog),
        # As the loads do: composite_key replaces the required primary_key.
        "keys": _texts(specs.get("composite_key")) or ([primary] if primary else []),
        "partition_columns": _texts(specs.get("partition_columns")),
        "vacuum_hours": _text(meta.get("vacuum_hours")),
        "lease_wait_seconds": _text(meta.get("lease_wait_seconds")),
        "optimize": {
            "enabled": optimize.get("enabled") is True,
            "zorder_by": _texts(optimize.get("zorder_by")),
            "where": [
                f"{_text(name)} = {_text(value)}"
                for name, value in _mapping(optimize.get("where")).items()
                if _text(value) is not None
            ],
        },
        "selection_file": _text(selection.get("sql_file"))
        if selection.get("enabled") is True
        else None,
        "schema": [
            {
                "name": _text(field.get("name")),
                "type": _text(field.get("type")),
                "nullable": field.get("nullable", True) is not False,
            }
            for field in (fields if isinstance(fields, list) else [])
            if isinstance(field, dict)
        ],
        "checks": _checks(document.get("data_quality_checks")),
    }


def _checks(groups: object) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    for group in groups if isinstance(groups, list) else []:
        if not isinstance(group, dict):
            continue
        listed = group.get("checks")
        for check in listed if isinstance(listed, list) else []:
            if not isinstance(check, dict):
                continue
            bounds = _mapping(check.get("range"))
            checks.append(
                {
                    "group": _text(group.get("check_group_identifier")) or "",
                    "description": _text(group.get("description")),
                    "run_type": (_text(group.get("run_type")) or "").strip().upper(),
                    "column": _text(group.get("column")),
                    "name": (_text(check.get("name")) or "").strip(),
                    "threshold": _text(check.get("threshold")),
                    "range": [
                        f"{_text(name)} = {_text(value)}"
                        for name, value in bounds.items()
                        if _text(value) is not None
                    ],
                    "sql": _text(check.get("sql_query_fail_dataset")),
                    "status": "not_run",
                }
            )
    return checks


def _address(section: object, current_catalog: str) -> dict[str, Any]:
    values = _mapping(section)
    name, table_format = _text(values.get("name")), _text(values.get("format"))
    described: dict[str, Any] = {"table": name, "format": table_format, "identity": None}
    try:
        catalog = normalize_catalog(values.get("catalog"))
        namespace = normalize_namespace(values.get("namespace"))
        described["identity"] = table_identity(
            catalog, list(namespace), name or "", current_catalog=current_catalog
        )
    except ValueError:
        return described
    described["table"] = ".".join(part for part in (catalog, *namespace, name) if part)
    return described


def _mapping(value: object) -> dict[Any, Any]:
    return value if isinstance(value, dict) else {}


def _text(value: object) -> str | None:
    return shorten(str(value)) if isinstance(value, _SCALARS) else None


def _texts(value: object) -> list[str]:
    items = value if isinstance(value, list) else [value]
    return [text for item in items if (text := _text(item)) is not None]
