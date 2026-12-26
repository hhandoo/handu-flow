"""Delta table surgery for the failure QA area: lost history, lost files, tampered state.

These helpers change a table's files directly, the way log cleanup
(``delta.logRetentionDuration``) or a VACUUM by another job would, so a test can build the
exact state deterministically instead of waiting for retention periods to pass.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from hf_qa_failure_faults import table_location
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def checkpoint(spark: SparkSession, table: str) -> None:
    """Write a Delta checkpoint at the table's latest version."""

    location = spark.sql(f"DESCRIBE DETAIL {table}").first()["location"]
    jvm: Any = spark.sparkContext._jvm  # noqa: SLF001 - Delta has no SQL for a checkpoint
    jvm.org.apache.spark.sql.delta.DeltaLog.forTable(spark._jsparkSession, location).checkpoint()  # noqa: SLF001


def clear_delta_cache(spark: SparkSession) -> None:
    jvm: Any = spark.sparkContext._jvm  # noqa: SLF001
    jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()


def delete_commit_files(spark: SparkSession, table: str, versions: Iterable[int]) -> list[str]:
    """Remove the commit (and checksum) files of ``versions`` from the table's _delta_log."""

    log = table_location(spark, table) / "_delta_log"
    removed: list[str] = []
    for version in versions:
        stem = f"{version:020d}"
        for name in (f"{stem}.json", f"{stem}.crc", f".{stem}.json.crc", f".{stem}.crc.crc"):
            path = log / name
            if path.exists():
                path.unlink()
                removed.append(name)
    clear_delta_cache(spark)
    return removed


def data_files_of(spark: SparkSession, table: str, version: int, ids: Sequence[int]) -> set[Path]:
    """The data files that hold the rows with ``ids`` in the snapshot at ``version``."""

    rows = (
        spark.read.format("delta")
        .option("versionAsOf", version)
        .table(table)
        .where(F.col("id").isin(list(ids)))
        .select(F.input_file_name().alias("file"))
        .distinct()
        .collect()
    )
    return {Path(r["file"].replace("file://", "").replace("file:", "")) for r in rows}


def create_source_table(
    spark: SparkSession, table: str, schema: str, *, deletion_vectors: bool = False
) -> None:
    """A change-feed source; deletion vectors off so a DELETE removes whole files."""

    spark.sql(
        f"CREATE TABLE {table} ({schema}) USING DELTA TBLPROPERTIES ("
        "delta.enableChangeDataFeed = true, "
        f"delta.enableDeletionVectors = {'true' if deletion_vectors else 'false'})"
    )


def append_one_file(spark: SparkSession, table: str, schema: str, rows: Sequence[tuple]) -> None:
    """Append ``rows`` as exactly one data file (one Delta commit)."""

    frame = spark.createDataFrame(list(rows), schema).coalesce(1)
    frame.write.format("delta").mode("append").saveAsTable(table)
