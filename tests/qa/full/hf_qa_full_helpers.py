"""Helpers for the FULL_LOAD QA area (tests/qa/full).

Independent oracle only: expected rows come from the source read with Delta time travel
and plain Python. The Delta transaction log is read directly from ``_delta_log/*.json``
(not through handu-flow) to see which commit carries which data and properties. The row
hash is recomputed with hashlib over the documented JSON form. Nothing here calls
handu-flow's hashing, change-set or merge code.

The shared ``World.manifest`` always builds ``delta`` addresses, so ``full_manifest``
here can also build a manifest with another source or target ``format``.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import pytest
from hf_qa_helpers import World, change_free_lease_versions, row_key, table_rows
from pyspark.sql import SparkSession

from handuflow.data_flow_manager.dataclass.feed_meta import FeedMeta
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.dataclass.load_manifest import LoadManifest
from handuflow.data_flow_manager.dataclass.load_result import LoadResult
from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.dataclasses.address import Address

FULL = "FULL_LOAD"

# Documented names (docs/load-types.md "Metadata columns" and "Table properties"),
# written out here instead of imported from handu-flow.
METADATA_COLUMNS = (
    "__x_run_id",
    "__x_row_hash",
    "__x_load_type",
    "__x_ingestion_date",
    "__x_source_version",
)
P_LOAD_TYPE = "handuflow.loadType"
P_SOURCE_VERSION = "handuflow.sourceVersion"
P_SOURCE_TABLE_ID = "handuflow.sourceTableId"
HANDUFLOW_PROPERTIES = (P_LOAD_TYPE, P_SOURCE_VERSION, P_SOURCE_TABLE_ID)


# ------------------------------------------------------------------------------ tuning

LISTING_PARALLELISM = "spark.sql.sources.parallelPartitionDiscovery.parallelism"


@pytest.fixture(autouse=True)
def hf_qa_full_fast_listing(small_spark: SparkSession):
    """Test tuning only (import this fixture into a test module to apply it there).

    Every handu-flow load runs VACUUM, and Delta lists the table directory for it with
    spark.sql.sources.parallelPartitionDiscovery.parallelism tasks (default 10000). On a
    shared 4-CPU machine that one job dominates each load. Fewer tasks list the same files.
    """
    previous = small_spark.conf.get(LISTING_PARALLELISM, None)
    small_spark.conf.set(LISTING_PARALLELISM, "4")
    yield
    if previous is None:
        small_spark.conf.unset(LISTING_PARALLELISM)
    else:
        small_spark.conf.set(LISTING_PARALLELISM, previous)


# ------------------------------------------------------------------------------ loads


def full_manifest(
    world: World,
    *,
    source: str = "src",
    target: str = "tgt",
    source_format: str = "delta",
    target_format: str = "delta",
    feed_id: str = "feed",
    vacuum_hours: int = 168,
    **feed_specs: Any,
) -> LoadManifest:
    """A FULL_LOAD manifest like World.manifest, with any source/target format."""
    if "primary_key" not in feed_specs and not feed_specs.get("composite_key"):
        feed_specs["primary_key"] = "id"
    return LoadManifest(
        feed_meta=FeedMeta(unique_identifier=feed_id, vacuum_hours=vacuum_hours),
        source_address=Address(None, (world.source_db,), source, source_format),
        target_address=Address(None, (world.target_db,), target, target_format),
        load_type=FULL,
        feed_specs=FeedSpecs(**feed_specs),
    )


def run_manifest(world: World, manifest: LoadManifest, run_id: str = "qa-run") -> LoadResult:
    return STRATEGIES[manifest.load_type](manifest, world.context(run_id)).execute()


@dataclass
class Outcome:
    result: LoadResult | None
    error: BaseException | None


def attempt(action: Callable[[], LoadResult]) -> Outcome:
    """Run a load and keep its result or its error (for tests with two acceptable outcomes)."""
    try:
        return Outcome(action(), None)
    except Exception as error:  # noqa: BLE001 - the caller asserts on the error
        return Outcome(None, error)


# ------------------------------------------------------------------------------ tables


def table_exists(spark: SparkSession, table: str) -> bool:
    return bool(spark.catalog.tableExists(table))


def table_id(spark: SparkSession, table: str) -> str:
    return str(spark.sql(f"DESCRIBE DETAIL {table}").first()["id"])


def table_format(spark: SparkSession, table: str) -> str:
    return str(spark.sql(f"DESCRIBE DETAIL {table}").first()["format"])


def partition_columns(spark: SparkSession, table: str) -> list[str]:
    return list(spark.sql(f"DESCRIBE DETAIL {table}").first()["partitionColumns"])


def properties(spark: SparkSession, table: str) -> dict[str, str]:
    return {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}


def handuflow_properties(spark: SparkSession, table: str) -> dict[str, str]:
    return {k: v for k, v in properties(spark, table).items() if k.startswith("handuflow.")}


def table_location(spark: SparkSession, table: str) -> Path:
    location = spark.sql(f"DESCRIBE DETAIL {table}").first()["location"]
    return Path(unquote(urlparse(location).path))


def schema_of(spark: SparkSession, table: str, version: int | None = None) -> list[tuple[str, str]]:
    """(name, type) of every column, as of a version when given (Delta time travel)."""
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    frame = reader.load(str(table_location(spark, table)))
    return [(f.name, f.dataType.simpleString()) for f in frame.schema.fields]


def business_schema(pairs: Sequence[tuple[str, str]]) -> list[tuple[str, str]]:
    return [(name, kind) for name, kind in pairs if not name.startswith("__x_")]


def history(spark: SparkSession, table: str) -> list[tuple[int, str, dict[str, Any]]]:
    rows = spark.sql(f"DESCRIBE HISTORY {table}").collect()
    return sorted(
        (int(r["version"]), str(r["operation"]), dict(r["operationParameters"] or {})) for r in rows
    )


def staging_tables(spark: SparkSession, staging_db: str) -> list[str]:
    """Non-temporary tables of the staging database (empty when it does not exist)."""
    if not spark.catalog.databaseExists(staging_db):
        return []
    return sorted(
        r["tableName"]
        for r in spark.sql(f"SHOW TABLES IN {staging_db}").collect()
        if not r["isTemporary"]
    )


@dataclass(frozen=True)
class Fingerprint:
    """Everything that must stay identical when a load does not touch a table."""

    latest_version: int
    table_id: str
    properties: tuple[tuple[str, str], ...]
    rows: tuple[tuple[Any, int], ...]


def fingerprint(spark: SparkSession, table: str) -> Fingerprint:
    rows = table_rows(spark, table)
    columns = sorted(spark.table(table).columns)
    counter = Counter(row_key(row, columns) for row in rows)
    # Change-free lease commits (checked by change_free_lease_versions) do not count:
    # a load that does not touch the table may still take and release its lease.
    lease = change_free_lease_versions(spark, table)
    versions = [v for v, _, _ in history(spark, table) if v not in lease]
    return Fingerprint(
        latest_version=max(versions),
        table_id=table_id(spark, table),
        properties=tuple(sorted(properties(spark, table).items())),
        rows=tuple(sorted(counter.items(), key=repr)),
    )


# ------------------------------------------------------------------------------ delta log


def delta_log(spark: SparkSession, table: str) -> dict[int, list[dict[str, Any]]]:
    """Every commit file of the table's _delta_log: version -> list of actions."""
    log_dir = table_location(spark, table) / "_delta_log"
    commits: dict[int, list[dict[str, Any]]] = {}
    for path in sorted(log_dir.glob("*.json")):
        parts = path.name.split(".")
        if len(parts) != 2 or not parts[0].isdigit():
            continue
        commits[int(parts[0])] = [
            json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line
        ]
    return commits


def data_change_versions(commits: dict[int, list[dict[str, Any]]]) -> list[int]:
    """Versions with an add or remove action marked dataChange=true."""
    found: list[int] = []
    for version, actions in commits.items():
        for action in actions:
            file_action = action.get("add") or action.get("remove")
            if file_action is not None and file_action.get("dataChange", False):
                found.append(version)
                break
    return sorted(found)


def commit_operation(actions: list[dict[str, Any]]) -> str | None:
    for action in actions:
        if "commitInfo" in action:
            return action["commitInfo"].get("operation")
    return None


def commit_configuration(actions: list[dict[str, Any]]) -> dict[str, str] | None:
    """The table configuration (properties) a commit's metaData action sets, if any."""
    for action in actions:
        if "metaData" in action:
            return dict(action["metaData"].get("configuration") or {})
    return None


def configuration_as_of(commits: dict[int, list[dict[str, Any]]], version: int) -> dict[str, str]:
    """Table properties in effect at ``version``: the last metaData action up to it."""
    current: dict[str, str] = {}
    for v in sorted(commits):
        if v > version:
            break
        configuration = commit_configuration(commits[v])
        if configuration is not None:
            current = configuration
    return current


def added_partition_values(actions: list[dict[str, Any]]) -> list[dict[str, str]]:
    return [a["add"].get("partitionValues") or {} for a in actions if "add" in a]


# ------------------------------------------------------------------------------ row hash


def expected_row_hash(row: dict[str, Any], columns: Sequence[str]) -> str:
    """docs/load-types.md: SHA-256 of the business columns in sorted column-name order,
    serialized with to_json (null fields left out). Only for INT/BIGINT/STRING values,
    whose JSON form is unambiguous (compact separators, UTF-8, no ASCII escaping)."""
    payload: dict[str, Any] = {}
    for name in sorted(columns):
        value = row[name]
        if value is None:
            continue
        assert isinstance(value, (int, str)) and not isinstance(value, bool), (
            f"oracle only recomputes the hash of int/string columns, got {name}={value!r}"
        )
        payload[name] = value
    text = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# ------------------------------------------------------------------------------ faults


def fail_save_as_table(monkeypatch: Any, match: Callable[[str], bool], message: str) -> list[str]:
    """Make DataFrameWriter.saveAsTable raise for table names ``match`` accepts.

    Returns the list of names that were refused (filled as the load runs).
    """
    from pyspark.sql.readwriter import DataFrameWriter

    original = DataFrameWriter.saveAsTable
    refused: list[str] = []

    def patched(self: Any, name: str, *args: Any, **kwargs: Any) -> None:
        if match(name):
            refused.append(name)
            raise RuntimeError(message)
        return original(self, name, *args, **kwargs)

    monkeypatch.setattr(DataFrameWriter, "saveAsTable", patched)
    return refused


def names_table(name: str, database: str, table: str | None = None) -> bool:
    """Whether a (possibly back-quoted) identifier names a table of ``database``."""
    parts = [p.strip("`").lower() for p in name.split(".")]
    if database.lower() not in parts:
        return False
    return table is None or parts[-1] == table.lower()
