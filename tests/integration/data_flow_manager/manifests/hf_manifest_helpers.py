"""Shared data and helpers for the stage 4 (build load manifests) contract tests."""

from __future__ import annotations

import copy
from typing import Any

from handuflow.platform.storage.providers.local import LocalStorageProvider

LOGGER_PREFIX = "HFMan"

CONFIG = """[DEFAULT]
system_name={system_name}
environment=local

[STAGING_LAYER]
catalog=spark_catalog
namespace_comma_separated=staging
table_prefix=t_stg__
table_suffix=__DO_NOT_DELETE
format=delta

[LOGGING]
type=standard
log_format=%(levelname)s|%(message)s
log_directory_name=logs
log_file_name=hf_log
default_log_level=10
"""

# A feed in the shape of the shipped sandbox feeds.
FEED: dict[str, Any] = {
    "feed_meta": {
        "unique_identifier": "orders",
        "vacuum_hours": 336,
        "depends_on": ["customers"],
        "pipeline": "nightly_ingest",
    },
    "load_details": {"type": "FULL_LOAD"},
    "source": {
        "catalog": "spark_catalog",
        "namespace": ["raw", "sales"],
        "name": "orders",
        "format": "delta",
    },
    "target": {
        "catalog": None,
        "namespace": ["curated"],
        "name": "orders_clean",
        "format": "delta",
    },
    "feed_specs": {"primary_key": "id"},
    "data_quality_checks": [
        {
            "check_group_identifier": "orders_dq",
            "description": "null check",
            "run_type": "PRE_LOAD",
            "column": "id",
            "checks": [{"name": "null_check"}],
        }
    ],
}

DELETE = object()


def feed(**changes: Any) -> dict[str, Any]:
    """Return a copy of FEED with {"a.b": value} changes; DELETE removes the key."""

    result = copy.deepcopy(FEED)
    for dotted, value in changes.items():
        *parents, last = dotted.split(".")
        node: Any = result
        for part in parents:
            node = node[part]
        if value is DELETE:
            del node[last]
        else:
            node[last] = copy.deepcopy(value)
    return result


class RecordingPlanner:
    """Stands in for LoadPlanner and keeps the manifests it was given."""

    received: list[Any] | None = None

    def build_plan(self, manifests: list[Any]) -> str:
        RecordingPlanner.received = manifests
        return "plan"

    def print_execution_tree(self, plan: Any) -> None:
        pass


class RecordingDispatcher:
    """Stands in for LoadDispatcher and loads nothing."""

    plans: list[Any] = []

    def __init__(self, config_context: Any) -> None:
        pass

    def dispatch_plan(self, plan: Any) -> None:
        RecordingDispatcher.plans.append(plan)


class RecordingLocalProvider(LocalStorageProvider):
    """Local storage that remembers every path read through it."""

    def __init__(self) -> None:
        self.reads: list[str] = []

    def read(self, spath: Any, **kwargs: Any) -> bytes:
        self.reads.append(spath.uri)
        return super().read(spath, **kwargs)
