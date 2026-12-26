"""Shared helpers for the enterprise QA suite (tests/qa).

Two ways to run handu-flow against real Delta tables:

- ``World.load(...)`` runs one load strategy directly, as the load dispatcher does, with
  a minimal stand-in for the ConfigurationContext.
- ``Project`` writes a real project directory (config.ini + feed YAML) and runs
  ``Orchestrator.run()`` end to end: validation, data quality, planning, parallel loads.

Expected results are computed by an independent oracle: plain Python over rows read
from the source with Delta time travel (``versionAsOf``). Nothing here calls handu-flow's
own change-feed, hashing or merge code to build an expected result.
"""

from __future__ import annotations

import configparser
import datetime as dt
import json
import logging
import math
import uuid
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import yaml
from pyspark.sql import DataFrame, SparkSession

from handuflow.data_flow_manager.dataclass.feed_meta import FeedMeta
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.dataclass.load_manifest import LoadManifest
from handuflow.data_flow_manager.dataclass.load_result import LoadResult
from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.dataclasses.address import Address
from handuflow.dataclasses.staging_layer import StagingLayerConfiguration

LOGGER_PREFIX = "HFQA"
METADATA_PREFIX = "__x_"
SCD2_COLUMNS = ("__x_valid_from", "__x_valid_to", "__x_is_current", "__x_is_deleted")


# In the staging schema after a complete run, beside the staging tables (docs/restore.md).
RESTORE_POINTS = "t_system_restore"


def unique_tag() -> str:
    return uuid.uuid4().hex[:10]


# ------------------------------------------------------------------------------ values


def normalize(value: Any) -> Any:
    """Make a value comparable and hashable: rows, lists, maps, NaN, -0.0."""
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        return 0.0 if value == 0.0 else value
    if isinstance(value, dict):
        return tuple(sorted((k, normalize(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return tuple(normalize(v) for v in value)
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    if hasattr(value, "asDict"):  # pyspark Row (struct)
        return tuple(sorted((k, normalize(v)) for k, v in value.asDict(recursive=False).items()))
    return value


def row_key(row: dict[str, Any], columns: Sequence[str]) -> tuple[Any, ...]:
    return tuple(normalize(row.get(column)) for column in columns)


def assert_same_rows(
    expected: Iterable[dict[str, Any]],
    actual: Iterable[dict[str, Any]],
    columns: Sequence[str],
    *,
    label: str = "",
) -> None:
    """Multiset equality of rows on ``columns``, with a readable diff on failure."""
    expected_counter = Counter(row_key(row, columns) for row in expected)
    actual_counter = Counter(row_key(row, columns) for row in actual)
    if expected_counter == actual_counter:
        return
    missing = expected_counter - actual_counter
    unexpected = actual_counter - expected_counter
    raise AssertionError(
        f"{label} rows differ on columns {list(columns)}:\n"
        f"  expected {sum(expected_counter.values())} rows, got {sum(actual_counter.values())}\n"
        f"  missing from actual ({sum(missing.values())}): {list(missing.items())[:10]}\n"
        f"  unexpected in actual ({sum(unexpected.values())}): {list(unexpected.items())[:10]}"
    )


def business_columns(columns: Iterable[str]) -> list[str]:
    return [c for c in columns if not c.startswith(METADATA_PREFIX)]


# ------------------------------------------------------------------------------ oracle


def latest_version(spark: SparkSession, table: str) -> int:
    return int(spark.sql(f"DESCRIBE HISTORY {table}").selectExpr("max(version)").first()[0])


def snapshot(spark: SparkSession, table: str, version: int | None = None) -> list[dict[str, Any]]:
    """Rows of a Delta table, optionally as of a version (Delta time travel)."""
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    location = spark.sql(f"DESCRIBE DETAIL {table}").first()["location"]
    return [row.asDict(recursive=True) for row in reader.load(location).collect()]


def table_rows(spark: SparkSession, table: str, where: str | None = None) -> list[dict[str, Any]]:
    frame: DataFrame = spark.table(table)
    if where:
        frame = frame.where(where)
    return [row.asDict(recursive=True) for row in frame.collect()]


def expected_current_state(
    snapshot_rows: list[dict[str, Any]], key: Sequence[str]
) -> dict[tuple[Any, ...], dict[str, Any]]:
    """The source snapshot keyed by business key (keys must be unique in the snapshot)."""
    state: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in snapshot_rows:
        k = row_key(row, key)
        assert k not in state, f"oracle: duplicate key {k} in source snapshot"
        state[k] = row
    return state


def table_property(spark: SparkSession, table: str, key: str) -> str | None:
    for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect():
        if row["key"] == key:
            return row["value"]
    return None


# The target lease (C30) adds change-free commits to every leased target: acquire,
# heartbeat and release, each ``UPDATE ... WHERE false`` (design guarantee 9). Their
# userMetadata is a lease record. They are told apart from data commits with Delta's
# own history only, never with handu-flow code.
LEASE_RECORD_PREFIX = "handuflow:lease:"
_CREATE_OPERATIONS = frozenset(
    {"CREATE TABLE AS SELECT", "CREATE OR REPLACE TABLE AS SELECT", "CREATE TABLE"}
)
_CHANGE_METRICS = (
    "numAddedFiles",
    "numRemovedFiles",
    "numUpdatedRows",
    "numOutputRows",
    "numInsertedRows",
    "numDeletedRows",
    "numCopiedRows",
    "numAddedChangeFiles",
)


def _commit_actions(location: str, version: int) -> list[dict[str, Any]]:
    """The actions of one commit, read from the table's JSON log file."""

    path = Path(location.removeprefix("file:")) / "_delta_log" / f"{version:020d}.json"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def change_free_lease_versions(spark: SparkSession, table: str) -> set[int]:
    """Versions of the table's lease commits, each proven to change nothing.

    A commit whose userMetadata is a lease record and that is not the creating
    commit (design 3.4: the create is the acquire and carries the first load's data)
    must be an UPDATE whose log file holds only ``commitInfo`` and ``txn`` actions: no
    file added or removed, no change file, no metadata or protocol change. On a
    ``delta.appendOnly`` target, where Delta refuses UPDATE, it is a WRITE that may add
    files of zero rows. Operation metrics, where Delta reports them, must be zero.
    Anything else fails the calling test here: a lease commit is never left out of a
    history silently, and a missing metric or log file is not taken for "no change".
    """

    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    assert detail is not None, table
    append_only = str(detail["properties"].get("delta.appendOnly", "")).lower() == "true"
    versions: set[int] = set()
    for r in spark.sql(f"DESCRIBE HISTORY {table}").collect():
        metadata = r["userMetadata"] or ""
        if not metadata.startswith(LEASE_RECORD_PREFIX) or r["operation"] in _CREATE_OPERATIONS:
            continue
        version = int(r["version"])
        label = f"{table} v{version}: a lease commit"
        empty_append = append_only and r["operation"] == "WRITE"
        assert r["operation"] == "UPDATE" or empty_append, f"{label} is a {r['operation']}"
        for action in _commit_actions(detail["location"], version):
            (kind,) = action.keys()
            if kind == "add" and empty_append:
                stats = json.loads(action["add"].get("stats") or "{}")
                assert stats.get("numRecords") == 0, f"{label} added rows: {action}"
                continue
            assert kind in {"commitInfo", "txn"}, f"{label} changed the table: {action}"
        metrics = dict(r["operationMetrics"] or {})
        ignored = {"numAddedFiles"} if empty_append else set()
        changed = {
            k: metrics[k]
            for k in _CHANGE_METRICS
            if k not in ignored and str(metrics.get(k, "0")) != "0"
        }
        assert not changed, f"{label} changed data: {changed}"
        versions.add(version)
    return versions


def latest_data_version(spark: SparkSession, table: str) -> int:
    """The newest version that is not a change-free lease commit."""

    lease = change_free_lease_versions(spark, table)
    return max(v for v, _ in history_operations(spark, table) if v not in lease)


def history_operations(spark: SparkSession, table: str) -> list[tuple[int, str]]:
    return sorted(
        (int(r["version"]), r["operation"])
        for r in spark.sql(f"DESCRIBE HISTORY {table}").select("version", "operation").collect()
    )


def check_scd2_invariants(rows: list[dict[str, Any]], key: Sequence[str]) -> list[str]:
    """Return every violation of the SCD2 invariants of docs/load-types.md (empty = OK).

    Independent re-statement: per key, at most one current row; current <=> valid_to NULL;
    deleted rows never current; versions do not overlap; closed versions end where the
    next version starts unless the key was deleted in between.
    """
    problems: list[str] = []
    by_key: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for row in rows:
        by_key.setdefault(row_key(row, key), []).append(row)
    for k, versions in by_key.items():
        current = [v for v in versions if v["__x_is_current"]]
        if len(current) > 1:
            problems.append(f"{k}: {len(current)} current rows")
        for v in versions:
            if bool(v["__x_is_current"]) != (v["__x_valid_to"] is None):
                problems.append(
                    f"{k}: is_current={v['__x_is_current']} but valid_to={v['__x_valid_to']}"
                )
            if v["__x_is_deleted"] and v["__x_is_current"]:
                problems.append(f"{k}: deleted row is current")
            if v["__x_valid_to"] is not None and v["__x_valid_to"] < v["__x_valid_from"]:
                problems.append(f"{k}: valid_to before valid_from")
        ordered = sorted(versions, key=lambda v: v["__x_valid_from"])
        for before, after in zip(ordered, ordered[1:], strict=False):
            if before["__x_valid_to"] is None:
                problems.append(f"{k}: an open version is followed by another version")
                continue
            if before["__x_valid_to"] > after["__x_valid_from"]:
                problems.append(
                    f"{k}: versions overlap ({before['__x_valid_to']} > {after['__x_valid_from']})"
                )
            if not before["__x_is_deleted"] and before["__x_valid_to"] != after["__x_valid_from"]:
                problems.append(f"{k}: gap between versions without a delete")
    return problems


# ------------------------------------------------------------------------------ world


@dataclass
class World:
    """Fresh source, target and staging databases for one test (unique names)."""

    spark: SparkSession
    tag: str = field(default_factory=unique_tag)
    logger: logging.Logger | None = None

    def __post_init__(self) -> None:
        self.source_db = f"qa_src_{self.tag}"
        self.target_db = f"qa_tgt_{self.tag}"
        self.staging_db = f"qa_stg_{self.tag}"
        if self.logger is None:
            self.logger = logging.getLogger(f"{LOGGER_PREFIX}{self.tag}")
        self.spark.sql(f"CREATE DATABASE IF NOT EXISTS {self.source_db}")

    def drop(self) -> None:
        for name in (self.source_db, self.target_db, self.staging_db):
            self.spark.sql(f"DROP DATABASE IF EXISTS {name} CASCADE")

    # tables ------------------------------------------------------------------
    def src(self, name: str = "src") -> str:
        return f"{self.source_db}.{name}"

    def tgt(self, name: str = "tgt") -> str:
        return f"{self.target_db}.{name}"

    def create_source(
        self,
        schema: str,
        rows: Sequence[tuple[Any, ...]] = (),
        *,
        name: str = "src",
        change_feed: bool = True,
        partitioned_by: Sequence[str] = (),
    ) -> str:
        table = self.src(name)
        props = "TBLPROPERTIES (delta.enableChangeDataFeed = true)" if change_feed else ""
        parts = f"PARTITIONED BY ({', '.join(partitioned_by)})" if partitioned_by else ""
        self.spark.sql(f"CREATE TABLE {table} ({schema}) USING DELTA {parts} {props}")
        if rows:
            self.insert(schema, rows, name=name)
        return table

    def insert(self, schema: str, rows: Sequence[tuple[Any, ...]], *, name: str = "src") -> None:
        """Append ``rows`` (one Delta commit). Columns are matched by name."""
        table = self.src(name)
        frame = self.spark.createDataFrame(list(rows), schema)
        target_columns = self.spark.table(table).columns
        if set(frame.columns) == set(target_columns):
            frame = frame.select(*target_columns)
        frame.write.format("delta").mode("append").saveAsTable(table)

    def sql(self, statement: str) -> None:
        self.spark.sql(statement)

    # one load ------------------------------------------------------------------
    def manifest(
        self,
        load_type: str,
        *,
        source: str = "src",
        target: str = "tgt",
        feed_id: str = "feed",
        vacuum_hours: int = 168,
        **feed_specs: Any,
    ) -> LoadManifest:
        if "primary_key" not in feed_specs and not feed_specs.get("composite_key"):
            feed_specs["primary_key"] = "id"
        return LoadManifest(
            feed_meta=FeedMeta(unique_identifier=feed_id, vacuum_hours=vacuum_hours),
            source_address=Address(None, (self.source_db,), source, "delta"),
            target_address=Address(None, (self.target_db,), target, "delta"),
            load_type=load_type,
            feed_specs=FeedSpecs(**feed_specs),
        )

    def context(self, run_id: str = "qa-run") -> Any:
        return SimpleNamespace(
            run_id=run_id,
            staging_layer=StagingLayerConfiguration(
                catalog=None,
                namespace=(self.staging_db,),
                table_prefix="t_",
                table_suffix="_s",
                format="delta",
            ),
            spark_config=SimpleNamespace(spark=self.spark),
            logging=SimpleNamespace(logger=self.logger),
        )

    def load(self, load_type: str, *, run_id: str = "qa-run", **manifest_kwargs: Any) -> LoadResult:
        manifest = self.manifest(load_type, **manifest_kwargs)
        return STRATEGIES[manifest.load_type](manifest, self.context(run_id)).execute()


# ------------------------------------------------------------------------------ project


@dataclass
class Project:
    """A real handu-flow project directory, run with Orchestrator.run()."""

    root: Path
    staging_db: str
    system_name: str = field(default_factory=lambda: f"HFQA{unique_tag()}")
    feeds: dict[str, dict[str, Any]] = field(default_factory=dict)
    files: dict[str, str] = field(default_factory=dict)
    log_type: str = "standard"

    def add_feed(self, relative_path: str, feed: dict[str, Any]) -> None:
        self.feeds[relative_path] = feed

    def write(self) -> Path:
        self.root.mkdir(parents=True, exist_ok=True)
        config = configparser.ConfigParser(interpolation=None)
        config["DEFAULT"] = {"system_name": self.system_name, "environment": "qa"}
        config["STAGING_LAYER"] = {
            "catalog": "spark_catalog",
            "namespace_comma_separated": self.staging_db,
            "table_prefix": "t_stg__",
            "table_suffix": "__qa",
            "format": "delta",
        }
        config["LOGGING"] = {
            "type": self.log_type,
            "log_directory_name": "logs",
            "log_file_name": "hf_qa",
            "default_log_level": "20",
            "log_retention_days": "7",
        }
        with open(self.root / "config.ini", "w", encoding="utf-8") as handle:
            config.write(handle)
        for relative_path, feed in self.feeds.items():
            path = self.root / "feed_configuration" / relative_path
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(yaml.safe_dump(feed, sort_keys=False), encoding="utf-8")
        for relative_path, text in self.files.items():
            path = self.root / relative_path
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
        return self.root

    def run(self, spark: SparkSession) -> Any:
        from handuflow import Orchestrator

        self.write()
        try:
            return Orchestrator(spark, str(self.root)).run()
        finally:
            close_logger(self.system_name)

    def log_text(self) -> str:
        return "\n".join(
            p.read_text(encoding="utf-8") for p in sorted(self.root.glob("logs/**/*.log"))
        )


def feed_yaml(
    feed_id: str,
    load_type: str,
    source: tuple[str, str],
    target: tuple[str, str],
    *,
    primary_key: str | None = "id",
    checks: list[dict[str, Any]] | None = None,
    depends_on: list[str] | None = None,
    **feed_specs: Any,
) -> dict[str, Any]:
    """A feed YAML document. ``source``/``target`` are (namespace, table)."""
    specs: dict[str, Any] = {}
    if primary_key:
        specs["primary_key"] = primary_key
    specs.update(feed_specs)
    meta: dict[str, Any] = {"unique_identifier": feed_id, "vacuum_hours": 168}
    if depends_on:
        meta["depends_on"] = depends_on
    return {
        "feed_meta": meta,
        "load_details": {"type": load_type},
        "source": {"catalog": None, "namespace": [source[0]], "name": source[1], "format": "delta"},
        "target": {"catalog": None, "namespace": [target[0]], "name": target[1], "format": "delta"},
        "feed_specs": specs,
        "data_quality_checks": checks
        if checks is not None
        else [
            {
                "check_group_identifier": f"{feed_id}_post_rows",
                "description": "no NULL keys in the target",
                "run_type": "POST_LOAD",
                "column": primary_key or "id",
                "checks": [{"name": "null_check"}],
            }
        ],
    }


def close_logger(name: str) -> None:
    logger = logging.getLogger(name)
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()


def ts(text: str) -> dt.datetime:
    return dt.datetime.fromisoformat(text)


def dec(text: str) -> Decimal:
    return Decimal(text)
