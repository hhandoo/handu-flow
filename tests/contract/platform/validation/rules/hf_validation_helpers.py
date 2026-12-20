"""Shared data and helpers for the stage 2 (validate) contract tests."""

from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any

from handuflow.platform.exceptions.errors.validation import ValidationErrors

LOGGER_PREFIX = "HFVal"

# Sentinel for with_changes(): remove the key instead of setting it.
DELETE = object()

ERROR_NAMES = {
    id(value): name for name, value in vars(ValidationErrors).items() if not name.startswith("_")
}

# A feed in the shape the loader reads (load_manager.py): namespace is a list
# and catalog may be left empty.
VALID_FEED: dict[str, Any] = {
    "feed_meta": {
        "unique_identifier": "orders",
        "vacuum_hours": 168,
    },
    "load_details": {"type": "FULL_LOAD"},
    "source": {
        "catalog": "spark_catalog",
        "namespace": ["raw"],
        "name": "orders",
        "format": "delta",
    },
    "target": {
        "catalog": "spark_catalog",
        "namespace": ["curated"],
        "name": "orders",
        "format": "delta",
    },
    "feed_specs": {"primary_key": "id"},
    "data_quality_checks": [
        {
            "check_group_identifier": "orders_dq",
            "description": "Pre-load null check on id",
            "run_type": "PRE_LOAD",
            "column": "id",
            "checks": [{"name": "null_check"}],
        }
    ],
}

CONFIG = {
    "DEFAULT": {"system_name": "{system_name}", "environment": "local"},
    "STAGING_LAYER": {
        "catalog": "spark_catalog",
        "namespace_comma_separated": "staging",
        "table_prefix": "t_stg__",
        "table_suffix": "__DO_NOT_DELETE",
        "format": "delta",
    },
    "LOGGING": {
        "type": "standard",
        "log_format": "%(levelname)s|%(message)s",
        "log_directory_name": "logs",
        "log_file_name": "hf_log",
        "backup_count": "5",
        "max_bytes": "1048576",
        "default_log_level": "10",
        "log_retention_days": "7",
    },
}


def valid_feed(**changes: Any) -> dict[str, Any]:
    """Return a deep copy of VALID_FEED with dotted-path changes applied."""

    return with_changes(VALID_FEED, changes)


def with_changes(document: Mapping[str, Any], changes: Mapping[str, Any]) -> dict[str, Any]:
    """Apply {"a.b.c": value} changes to a copy; DELETE removes the key.

    A numeric path part indexes into a list, e.g. "data_quality_checks.0.column".
    """

    result = copy.deepcopy(dict(document))
    for dotted, value in changes.items():
        *parents, last = dotted.split(".")
        node: Any = result
        for part in parents:
            node = node[int(part)] if isinstance(node, list) else node[part]
        key: Any = int(last) if isinstance(node, list) else last
        if value is DELETE:
            del node[key]
        else:
            node[key] = copy.deepcopy(value)
    return result


def render_config(system_name: str, overrides: Mapping[str, Mapping[str, str]] | None) -> str:
    sections = copy.deepcopy(CONFIG)
    sections["DEFAULT"]["system_name"] = system_name
    for section, values in (overrides or {}).items():
        sections.setdefault(section, {}).update(values)
    blocks = [
        "\n".join([f"[{name}]", *(f"{key}={value}" for key, value in values.items())])
        for name, values in sections.items()
    ]
    return "\n\n".join(blocks) + "\n"


def error_name(error: Any) -> str:
    return ERROR_NAMES.get(id(error), repr(error))
