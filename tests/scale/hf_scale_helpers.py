"""World and oracles for the scale tests.

One CDC-enabled source table feeds four targets, one per load type, through the
Orchestrator. After every run each target is checked against an oracle that is
computed from the source's own Delta history, independently of the load code:

- FULL_LOAD and INCREMENTAL_CDC: the target equals the source snapshot.
- APPEND_LOAD: the target equals the first snapshot plus every row inserted since.
- SCD_TYPE_2: the target's history equals the history rebuilt from the source
  snapshot taken at each load, and the SCD2 invariants hold.

Business columns are compared as multisets (exceptAll in both directions), so a
duplicated, lost or altered row is reported.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterable
from dataclasses import dataclass, field
from functools import reduce
from pathlib import Path

from hf_qa_helpers import latest_data_version
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from handuflow import Orchestrator

ROWS = int(os.environ.get("HF_SCALE_ROWS", "2000000"))
KEY_SHIFT = 1_000_000_000_000
META = "__x_"

FEEDS = {
    "full": ("FULL_LOAD", ["id"], []),
    "append": ("APPEND_LOAD", ["id"], []),
    "cdc": ("INCREMENTAL_CDC", ["id"], ["category"]),
    "scd2": ("SCD_TYPE_2", ["id", "region"], []),
}

SOURCE_DDL = (
    "id BIGINT, region INT, name STRING, amount DECIMAL(18,2), category INT, "
    "note STRING, event_date DATE, updated_at TIMESTAMP"
)

FEED_YAML = """\
feed_meta:
  unique_identifier: "scale_{feed}"
  vacuum_hours: 168
load_details:
  type: "{load_type}"
source:
  catalog:
  namespace:
    - "{source_db}"
  name: "src"
  format: "delta"
target:
  catalog:
  namespace:
    - "{target_db}"
  name: "{feed}_tgt"
  format: "delta"
feed_specs:
  primary_key: "id"
{extra_specs}data_quality_checks:
  - check_group_identifier: "scale_{feed}_dq"
    description: "ids are present"
    run_type: "PRE_LOAD"
    column: "id"
    checks:
      - name: "null_check"
"""


def generate(ids: DataFrame, prefix: str) -> DataFrame:
    """Deterministic rows for the ids in ``ids`` (column ``id``)."""

    return ids.selectExpr(
        "CAST(id AS BIGINT) AS id",
        "CAST(id % 4 AS INT) AS region",
        f"CONCAT('{prefix}', id) AS name",
        "CAST((id % 100000) * 1.25 AS DECIMAL(18,2)) AS amount",
        "CAST(id % 50 AS INT) AS category",
        "CASE WHEN id % 3 = 0 THEN NULL ELSE CONCAT('note_', id) END AS note",
        "DATE_ADD(DATE'2024-01-01', CAST(id % 365 AS INT)) AS event_date",
        "TIMESTAMP_SECONDS(1704067200 + id % 86400) AS updated_at",
    )


def business_columns(frame: DataFrame) -> list[str]:
    return sorted(c for c in frame.columns if not c.startswith("_"))  # also drops __x_ columns


def union_all(frames: Iterable[DataFrame]) -> DataFrame:
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), frames)


@dataclass
class World:
    spark: SparkSession
    root: Path
    tag: str
    source_db: str
    target_db: str
    staging_db: str
    loaded_versions: list[int] = field(default_factory=list)
    appended: list[DataFrame] = field(default_factory=list)

    # ---------------------------------------------------------------- setup

    @classmethod
    def create(cls, spark: SparkSession, root: Path) -> World:
        tag = uuid.uuid4().hex[:8]
        world = cls(spark, root, tag, f"hfs_src_{tag}", f"hfs_tgt_{tag}", f"hfs_stg_{tag}")
        spark.sql(f"CREATE DATABASE {world.source_db}")
        spark.sql(f"CREATE DATABASE {world.target_db}")
        spark.sql(
            f"CREATE TABLE {world.source} ({SOURCE_DDL}) USING DELTA "
            "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        for feed, (load_type, keys, partitions) in FEEDS.items():
            extra = ""
            if len(keys) > 1:
                extra += "  composite_key:\n" + "".join(f'    - "{k}"\n' for k in keys)
            if partitions:
                extra += "  partition_columns:\n" + "".join(f'    - "{p}"\n' for p in partitions)
            feed_dir = root / "feed_configuration" / feed
            feed_dir.mkdir(parents=True)
            (feed_dir / f"{feed}.yml").write_text(
                FEED_YAML.format(
                    feed=feed,
                    load_type=load_type,
                    source_db=world.source_db,
                    target_db=world.target_db,
                    extra_specs=extra,
                ),
                encoding="utf-8",
            )
        (root / "config.ini").write_text(
            f"[DEFAULT]\nsystem_name=HFScale{tag}\nenvironment=local\n"
            f"[STAGING_LAYER]\ncatalog=spark_catalog\nnamespace_comma_separated={world.staging_db}\n"
            "table_prefix=t_stg__\ntable_suffix=__s\nformat=delta\n"
            "[LOGGING]\ntype=standard\nlog_format=%(asctime)s|%(levelname)s|%(message)s\n"
            "log_directory_name=logs\nlog_file_name=hf_scale_log\ndefault_log_level=20\n",
            encoding="utf-8",
        )
        return world

    def drop(self) -> None:
        for name in (self.source_db, self.target_db, self.staging_db):
            self.spark.sql(f"DROP DATABASE IF EXISTS {name} CASCADE")

    # --------------------------------------------------------------- access

    @property
    def source(self) -> str:
        return f"{self.source_db}.src"

    def target(self, feed: str) -> str:
        return f"{self.target_db}.{feed}_tgt"

    def sql(self, statement: str) -> None:
        self.spark.sql(statement.format(src=self.source))

    def insert(self, frame: DataFrame) -> None:
        """Insert rows into the source; APPEND_LOAD must append exactly these."""

        frame.write.format("delta").mode("append").saveAsTable(self.source)
        self.appended.append(frame)

    def version(self, table: str) -> int:
        history = self.spark.sql(f"DESCRIBE HISTORY {table}")
        return int(history.selectExpr("max(version)").first()[0])

    def data_version(self, table: str) -> int:
        """The newest version that is not a lease commit. Each lease commit is proven to
        change nothing first; one that does fails the calling test."""

        return latest_data_version(self.spark, table)

    def snapshot(self, table: str, version: int) -> DataFrame:
        return self.spark.sql(f"SELECT * FROM {table} VERSION AS OF {version}")

    def set_property(self, table: str, key: str, value: str) -> None:
        self.spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('{key}' = '{value}')")

    # ------------------------------------------------------------------ run

    def run(self, problems: list[str]) -> bool:
        """Run the Orchestrator once; on success remember the source version it loaded."""

        version = self.version(self.source)
        try:
            result = Orchestrator(self.spark, str(self.root)).run()
        except Exception as error:  # noqa: BLE001 - reported as a test problem
            problems.append(f"run raised {type(error).__name__}: {error}")
            return False
        if not result.success:
            problems.append(f"run failed at {result.stage}: {result.reason}")
            return False
        self.loaded_versions.append(version)
        return True


# =========================================================================== checks


def compare(name: str, expected: DataFrame, actual: DataFrame, problems: list[str]) -> None:
    """Multiset equality of the business columns (plus any _o_ oracle columns)."""

    columns = business_columns(expected) + sorted(
        c for c in expected.columns if c.startswith("_o_")
    )
    missing_columns = [c for c in columns if c not in actual.columns]
    if missing_columns:
        problems.append(f"{name}: target lacks columns {missing_columns}")
        return
    extra_columns = sorted(set(business_columns(actual)) - set(business_columns(expected)))
    if extra_columns:
        problems.append(f"{name}: target has unexpected columns {extra_columns}")
    exp = expected.select(*columns)
    act = actual.select(*columns)
    lost = exp.exceptAll(act)
    added = act.exceptAll(exp)
    lost_count, added_count = lost.count(), added.count()
    exp_count, act_count = exp.count(), act.count()
    if lost_count or added_count or exp_count != act_count:
        problems.append(
            f"{name}: expected {exp_count} rows, target has {act_count}; "
            f"{lost_count} expected rows missing, {added_count} unexpected rows. "
            f"Missing sample: {[r.asDict() for r in lost.limit(3).collect()]}; "
            f"unexpected sample: {[r.asDict() for r in added.limit(3).collect()]}"
        )


def check_unique_keys(name: str, frame: DataFrame, keys: list[str], problems: list[str]) -> None:
    duplicates = frame.groupBy(*keys).count().where("count > 1")
    count = duplicates.count()
    if count:
        problems.append(
            f"{name}: {count} keys appear more than once, e.g. "
            f"{[r.asDict() for r in duplicates.limit(3).collect()]}"
        )


def check_metadata(name: str, frame: DataFrame, max_version: int, problems: list[str]) -> None:
    needed = ["__x_run_id", "__x_row_hash", "__x_source_version"]
    absent = [c for c in needed if c not in frame.columns]
    if absent:
        problems.append(f"{name}: metadata columns missing: {absent}")
        return
    bad = frame.where(
        F.col("__x_run_id").isNull()
        | F.col("__x_row_hash").isNull()
        | F.col("__x_source_version").isNull()
        | (F.col("__x_source_version") > max_version)
    ).count()
    if bad:
        problems.append(
            f"{name}: {bad} rows have null metadata or __x_source_version > {max_version}"
        )


def state(columns: list[str]) -> Column:
    """The row's business state; to_json drops nulls, like the load's row hash."""

    return F.to_json(F.struct(*[F.col(c) for c in columns]))


def scd2_expected(world: World, keys: list[str]) -> DataFrame:
    """The SCD2 history implied by the source snapshot loaded at each run."""

    frames = [
        world.snapshot(world.source, version).withColumn("_li", F.lit(index))
        for index, version in enumerate(world.loaded_versions)
    ]
    rows = union_all(frames)
    columns = business_columns(rows)
    last = len(world.loaded_versions) - 1
    by_key = Window.partitionBy(*keys).orderBy("_li")
    rows = (
        rows.withColumn("_state", state(columns))
        .withColumn("_prev_li", F.lag("_li").over(by_key))
        .withColumn("_prev_state", F.lag("_state").over(by_key))
        .withColumn(
            "_start",
            (
                F.col("_prev_li").isNull()
                | (F.col("_prev_li") != F.col("_li") - 1)
                | (F.col("_prev_state") != F.col("_state"))
            ).cast("int"),
        )
        .withColumn(
            "_o_version",
            F.sum("_start").over(by_key.rowsBetween(Window.unboundedPreceding, 0)),
        )
    )
    versions = rows.groupBy(*columns, "_o_version").agg(
        F.min("_li").alias("_first"), F.max("_li").alias("_last")
    )
    by_version = Window.partitionBy(*keys).orderBy("_o_version")
    next_first = F.lead("_first").over(by_version)
    return versions.select(
        *columns,
        "_o_version",
        (F.col("_last") == last).alias("_o_current"),
        ((F.col("_last") < last) & (next_first.isNull() | (next_first > F.col("_last") + 1))).alias(
            "_o_deleted"
        ),
    )


def scd2_actual(target: DataFrame, keys: list[str]) -> DataFrame:
    order = Window.partitionBy(*keys).orderBy("__x_valid_from")
    return target.select(
        *business_columns(target),
        F.row_number().over(order).alias("_o_version"),
        F.col("__x_is_current").alias("_o_current"),
        F.col("__x_is_deleted").alias("_o_deleted"),
    )


def check_scd2_invariants(
    name: str, target: DataFrame, keys: list[str], problems: list[str]
) -> None:
    needed = ["__x_valid_from", "__x_valid_to", "__x_is_current", "__x_is_deleted"]
    absent = [c for c in needed if c not in target.columns]
    if absent:
        problems.append(f"{name}: SCD2 columns missing: {absent}")
        return
    checks = {
        "current flag disagrees with valid_to IS NULL": (
            F.col("__x_is_current") != F.col("__x_valid_to").isNull()
        ),
        "deleted row is current": F.col("__x_is_deleted") & F.col("__x_is_current"),
        "null flags or valid_from": (
            F.col("__x_is_current").isNull()
            | F.col("__x_is_deleted").isNull()
            | F.col("__x_valid_from").isNull()
        ),
        "valid_to before valid_from": F.col("__x_valid_to") < F.col("__x_valid_from"),
    }
    for label, condition in checks.items():
        bad = target.where(condition).count()
        if bad:
            problems.append(f"{name}: {bad} rows: {label}")
    current = target.where("__x_is_current")
    check_unique_keys(f"{name} (current rows)", current, keys, problems)
    order = Window.partitionBy(*keys).orderBy("__x_valid_from")
    paired = target.withColumn("_next_from", F.lead("__x_valid_from").over(order))
    gaps = paired.where(
        F.col("_next_from").isNotNull()
        & ~F.col("__x_is_deleted")
        & (F.col("__x_valid_to").isNull() | (F.col("__x_valid_to") != F.col("_next_from")))
    ).count()
    if gaps:
        problems.append(f"{name}: {gaps} closed versions do not end where the next one starts")
    overlaps = paired.where(
        F.col("_next_from").isNotNull()
        & F.col("__x_is_deleted")
        & (F.col("__x_valid_to").isNull() | (F.col("_next_from") < F.col("__x_valid_to")))
    ).count()
    if overlaps:
        problems.append(f"{name}: {overlaps} deleted versions overlap the next version")


def check_all(world: World, problems: list[str]) -> None:
    """Check every target against its oracle at the last loaded source version."""

    spark = world.spark
    version = world.loaded_versions[-1]
    source = world.snapshot(world.source, version)

    for feed, (_, keys, partitions) in FEEDS.items():
        name = f"{feed} ({FEEDS[feed][0]})"
        table = world.target(feed)
        if not spark.catalog.tableExists(table):
            problems.append(f"{name}: target {table} does not exist")
            continue
        target = spark.table(table)
        check_metadata(name, target, version, problems)
        if feed in ("full", "cdc"):
            compare(name, source, target, problems)
            check_unique_keys(name, target, keys, problems)
        elif feed == "append":
            # Every row ever inserted into the source; updates and deletes are ignored.
            expected = union_all(world.appended)
            compare(name, expected, target, problems)
        else:
            compare(name, scd2_expected(world, keys), scd2_actual(target, keys), problems)
            check_scd2_invariants(name, target, keys, problems)
            live = target.where("__x_is_current AND NOT __x_is_deleted")
            compare(f"{name} current rows", source, live, problems)
        if partitions:
            detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
            if list(detail["partitionColumns"]) != partitions:
                problems.append(
                    f"{name}: partitioned by {list(detail['partitionColumns'])}, "
                    f"expected {partitions}"
                )
