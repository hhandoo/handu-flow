"""Run the example handu-flow project in ``examples/handuflow_dir`` on a local Spark.

It creates a small ``demo.employee`` Delta table (9 rows, no NULL ``event_ts``, so the
pre-load null check passes) and runs the Orchestrator
over the three example feeds (``a`` depends on ``c``; ``b`` depends on ``c``), so the
feeds load in two waves.

Requirements: ``pip install "handu-flow[spark]"`` and Java 17 or 21.

    python examples/run_example.py
"""

from __future__ import annotations

from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from handuflow import Orchestrator

HANDUFLOW_DIR = Path(__file__).resolve().parent / "handuflow_dir"

ROWS = [
    (1, "Alice", 25, 55000.0, "2026-06-30 23:59:59.999+05:30"),
    (2, "Bob", 31, 62000.0, "2026-07-01 00:00:00.000+05:30"),
    (3, "Charlie", 28, 58000.0, "2026-07-05 10:15:30.123+05:30"),
    (4, "David", 35, 71000.0, "2026-07-10 18:45:12.456+05:30"),
    (5, "Emma", None, 54000.0, "2026-07-15 12:00:00.789+05:30"),
    (6, "Frank", 40, 85000.0, "2026-07-20 23:59:59.999+05:30"),
    (7, "Grace", 29, 60000.0, "2026-07-30 23:59:59.999+05:30"),
    (9, "Ivy", 10, 52000.0, "2026-08-01 00:00:00.000+05:30"),
    (10, "Jack", 11, 79000.0, "2026-07-31 08:00:00.000+05:30"),
]


def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("handu-flow example")
        .master("local[*]")
        .enableHiveSupport()
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def main() -> int:
    spark = build_spark()
    spark.sql("CREATE DATABASE IF NOT EXISTS demo")
    spark.createDataFrame(
        ROWS, "id INT, name STRING, age INT, salary DOUBLE, event_ts STRING"
    ).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        "demo.employee"
    )

    result = Orchestrator(spark, str(HANDUFLOW_DIR)).run()
    print(f"run_id={result.run_id} success={result.success} stage={result.stage}")
    if result.reason:
        print(f"reason={result.reason}")
    return 0 if result.success else 1


if __name__ == "__main__":
    raise SystemExit(main())
