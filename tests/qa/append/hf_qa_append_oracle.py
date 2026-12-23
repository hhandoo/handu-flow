"""Independent oracle and inspection helpers for the APPEND_LOAD QA tests.

Nothing here calls handu-flow's change-feed, hashing, staging or merge code to build
an expected result. Expected rows come from the source read with Delta time travel
(``versionAsOf``) and plain Python multisets; the operation of each source commit comes
from ``DESCRIBE HISTORY``. The only handu-flow code used is the staging-layer naming
(to *find* the staging table) and the error classes (to read an error code).
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections import Counter
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import pytest
from hf_qa_helpers import World, row_key, snapshot
from pyspark.sql import SparkSession

from handuflow.dataclasses.address import Address
from handuflow.platform.exceptions import HanduflowError

LOAD_TYPE = "APPEND_LOAD"
SV = "__x_source_version"
METADATA = (
    "__x_run_id",
    "__x_row_hash",
    "__x_load_type",
    "__x_ingestion_date",
    "__x_source_version",
)
METADATA_TYPES = {
    "__x_run_id": "string",
    "__x_row_hash": "string",
    "__x_load_type": "string",
    "__x_ingestion_date": "timestamp",
    "__x_source_version": "bigint",
}

# Source commit operations, as DESCRIBE HISTORY names them, that change no data rows.
NO_DATA_OPERATIONS = {
    "SET TBLPROPERTIES",
    "UNSET TBLPROPERTIES",
    "OPTIMIZE",
    "VACUUM START",
    "VACUUM END",
    "ADD COLUMNS",
    "DROP COLUMNS",
    "RENAME COLUMN",
    "CHANGE COLUMN",
    "UPGRADE PROTOCOL",
}
# Operations whose change feed holds only updates and/or deletes (no inserts).
UPDATE_DELETE_OPERATIONS = {"UPDATE", "DELETE"}
OVERWRITE_OPERATIONS = {"CREATE OR REPLACE TABLE AS SELECT", "REPLACE TABLE AS SELECT"}


# ----------------------------------------------------------------------------- hashing


def sha256_row(row: dict[str, Any], columns: Iterable[str]) -> str:
    """docs/load-types.md "Metadata columns": SHA-256 of the business columns in sorted
    column-name order, serialized as JSON (nulls left out, as Spark's to_json does).

    Only for rows of simple types (integers and plain strings).
    """

    payload = {name: row[name] for name in sorted(columns) if row.get(name) is not None}
    text = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# ----------------------------------------------------------------------------- history


def history(spark: SparkSession, table: str) -> list[dict[str, Any]]:
    rows = spark.sql(f"DESCRIBE HISTORY {table}").collect()
    out = [
        {
            "version": int(r["version"]),
            "operation": r["operation"],
            "parameters": dict(r["operationParameters"] or {}),
            "metrics": dict(r["operationMetrics"] or {}),
        }
        for r in rows
    ]
    return sorted(out, key=lambda e: e["version"])


def operations_after(spark: SparkSession, table: str, version: int) -> list[str]:
    """Operations of the commits after ``version``, oldest first."""

    return [e["operation"] for e in history(spark, table) if e["version"] > version]


def latest(spark: SparkSession, table: str) -> int:
    return max(e["version"] for e in history(spark, table))


def table_location(spark: SparkSession, table: str) -> Path:
    location = spark.sql(f"DESCRIBE DETAIL {table}").first()["location"]
    return Path(urlparse(location).path)


def log_configuration(spark: SparkSession, table: str, version: int) -> dict[str, str] | None:
    """The table properties set by the metaData action of one Delta commit (or None)."""

    path = table_location(spark, table) / "_delta_log" / f"{version:020d}.json"
    for line in path.read_text(encoding="utf-8").splitlines():
        action = json.loads(line)
        if "metaData" in action:
            return dict(action["metaData"].get("configuration") or {})
    return None


def table_id(spark: SparkSession, table: str) -> str:
    return spark.sql(f"DESCRIBE DETAIL {table}").first()["id"]


def properties(spark: SparkSession, table: str) -> dict[str, str]:
    return {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}


def column_types(spark: SparkSession, table: str) -> dict[str, str]:
    return {f.name: f.dataType.simpleString() for f in spark.table(table).schema.fields}


def table_exists(spark: SparkSession, table: str) -> bool:
    return bool(spark.catalog.tableExists(table))


def spark_now(spark: SparkSession) -> Any:
    return spark.sql("SELECT current_timestamp() AS t").first()["t"]


def change_feed_row_count(spark: SparkSession, table: str, start: int, end: int) -> int:
    """Rows of the source change feed for versions start..end, by plain Spark SQL."""

    return int(
        spark.sql(f"SELECT count(*) AS n FROM table_changes('{table}', {start}, {end})").first()[
            "n"
        ]
    )


# ----------------------------------------------------------------------------- oracle


def project(rows: Iterable[dict[str, Any]], columns: Sequence[str]) -> list[dict[str, Any]]:
    """Rows restricted to ``columns``; a column the row lacks is None."""

    return [{c: row.get(c) for c in columns} for row in rows]


def multiset(rows: Iterable[dict[str, Any]], columns: Sequence[str]) -> Counter:
    return Counter(row_key(row, columns) for row in rows)


def rows_from_counter(counter: Counter, columns: Sequence[str]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for key, count in counter.items():
        for _ in range(count):
            out.append(dict(zip(columns, key, strict=True)))
    return out


def snapshot_rows(
    spark: SparkSession, table: str, version: int, columns: Sequence[str]
) -> list[dict[str, Any]]:
    return project(snapshot(spark, table, version), columns)


def inserted_by_commit(
    spark: SparkSession,
    table: str,
    start: int,
    end: int,
    columns: Sequence[str],
    *,
    merge_key: Sequence[str] = (),
    restore: str = "error",
) -> list[dict[str, Any]]:
    """The rows each source commit in start..end inserted, as the change feed semantics of
    docs/load-types.md describe them, computed from time-travel snapshots only.

    - append write: rows at v minus rows at v-1 (multisets);
    - overwrite: every row at v ("a delete of every old row and an insert of every new row");
    - MERGE (with ``merge_key``): rows at v whose key is not present at v-1;
    - UPDATE, DELETE and metadata-only commits: nothing.
    ``restore`` says how to treat a RESTORE commit: "error" or "none" (no insert).
    Each returned row carries its commit version in ``__x_source_version``.
    """

    by_version = {e["version"]: e for e in history(spark, table)}
    out: list[dict[str, Any]] = []
    for version in range(start, end + 1):
        entry = by_version[version]
        operation = entry["operation"]
        mode = entry["parameters"].get("mode", "").strip('"')
        if operation in NO_DATA_OPERATIONS or operation in UPDATE_DELETE_OPERATIONS:
            continue
        if operation == "RESTORE":
            if restore == "none":
                continue
            raise AssertionError(f"oracle: RESTORE at version {version} has no defined inserts")
        now = snapshot_rows(spark, table, version, columns)
        if operation in OVERWRITE_OPERATIONS or (operation == "WRITE" and mode == "Overwrite"):
            added = multiset(now, columns)
        elif operation == "WRITE" and mode == "Append":
            before = snapshot_rows(spark, table, version - 1, columns)
            added = multiset(now, columns) - multiset(before, columns)
        elif operation == "MERGE" and merge_key:
            before_keys = {
                row_key(r, merge_key) for r in snapshot_rows(spark, table, version - 1, columns)
            }
            added = multiset([r for r in now if row_key(r, merge_key) not in before_keys], columns)
        else:
            raise AssertionError(f"oracle: unsupported operation {operation!r} at {version}")
        for row in rows_from_counter(added, columns):
            out.append({**row, SV: version})
    return out


def with_version(rows: Iterable[dict[str, Any]], version: int) -> list[dict[str, Any]]:
    return [{**row, SV: version} for row in rows]


def except_all(
    newer: Iterable[dict[str, Any]], older: Iterable[dict[str, Any]], columns: Sequence[str]
) -> list[dict[str, Any]]:
    """Rows of ``newer`` not in ``older`` as multisets (SQL EXCEPT ALL), in plain Python."""

    return rows_from_counter(multiset(newer, columns) - multiset(older, columns), columns)


# ----------------------------------------------------------------------------- checks


def metadata_problems(
    rows: Sequence[dict[str, Any]],
    business: Sequence[str],
    *,
    run_id: str,
    hash_check: bool = True,
) -> list[str]:
    """Violations of the documented metadata of rows written by one load."""

    problems: list[str] = []
    ingestion = {row["__x_ingestion_date"] for row in rows}
    if len(ingestion) > 1:
        problems.append(f"one load wrote several __x_ingestion_date values: {sorted(ingestion)}")
    for row in rows:
        if row["__x_run_id"] != run_id:
            problems.append(f"{row_key(row, business)}: __x_run_id {row['__x_run_id']!r}")
        if row["__x_load_type"] != LOAD_TYPE:
            problems.append(f"{row_key(row, business)}: __x_load_type {row['__x_load_type']!r}")
        if hash_check and row["__x_row_hash"] != sha256_row(row, business):
            problems.append(
                f"{row_key(row, business)}: __x_row_hash {row['__x_row_hash']} != "
                f"{sha256_row(row, business)}"
            )
    return problems


def staging_identifier(world: World, target: str = "tgt") -> str:
    """The staging table handu-flow uses for the world's target (naming only)."""

    address = Address(None, (world.target_db,), target, "delta")
    return world.context().staging_layer.get_table_identifier(address.namespace_str, target)


def error_code(error: BaseException) -> str | None:
    return error.code if isinstance(error, HanduflowError) else None


def warnings_of(caplog: Any, world: World) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == world.logger.name and record.levelno == logging.WARNING
    ]


@pytest.fixture(autouse=True)
def fast_file_listing(small_spark: SparkSession) -> Any:
    """Test speed only: VACUUM lists files with spark.sql.sources.parallelPartitionDiscovery
    .parallelism tasks (default 10000), which dominates tiny loads. Lowering it does not
    change what VACUUM deletes or what any load writes."""

    key = "spark.sql.sources.parallelPartitionDiscovery.parallelism"
    previous = small_spark.conf.get(key, None)
    small_spark.conf.set(key, "4")
    yield
    if previous is None:
        small_spark.conf.unset(key)
    else:
        small_spark.conf.set(key, previous)
