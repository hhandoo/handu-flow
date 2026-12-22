"""Shared data and helpers for the stage 3 (pre-load data quality) contract tests."""

from __future__ import annotations

import copy
from typing import Any

LOGGER_PREFIX = "HFDq"

CONFIG = """[DEFAULT]
system_name={system_name}
environment={environment}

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
log_retention_days=7
"""


def check_group(
    identifier: str = "orders_dq",
    *,
    column: str = "id",
    checks: list[dict[str, Any]] | None = None,
    run_type: str = "PRE_LOAD",
    **extra: Any,
) -> dict[str, Any]:
    """Return one data_quality_checks entry, as the validator accepts it."""

    return {
        "check_group_identifier": identifier,
        "description": f"{identifier} description",
        "run_type": run_type,
        "column": column,
        "checks": copy.deepcopy(checks or [{"name": "null_check"}]),
        **extra,
    }


def feed(
    database: str,
    table: str,
    *,
    identifier: str | None = None,
    catalog: str | None = "spark_catalog",
    groups: list[dict[str, Any]] | None = None,
    target_database: str = "curated",
    target_table: str | None = None,
) -> dict[str, Any]:
    """Return a feed in the shape the validator and loader use (source.name).

    PRE_LOAD checks run on the source table, POST_LOAD checks on the target table.
    """

    return {
        "feed_meta": {"unique_identifier": identifier or table, "vacuum_hours": 168},
        "load_details": {"type": "FULL_LOAD"},
        "source": {
            "catalog": catalog,
            "namespace": [database],
            "name": table,
            "format": "delta",
        },
        "target": {
            "catalog": catalog,
            "namespace": [target_database],
            "name": target_table or table,
            "format": "delta",
        },
        "feed_specs": {"primary_key": "id"},
        "data_quality_checks": groups if groups is not None else [check_group()],
    }
