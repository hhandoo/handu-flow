"""What every example here needs: a local Spark with Delta Lake, and an empty project folder.

Nothing is left behind: tables and files go to a temporary folder that is deleted at the end.
"""

from __future__ import annotations

import os
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

CONFIG_INI = """\
[DEFAULT]
system_name=ExampleShop
environment=dev

[STAGING_LAYER]
catalog=spark_catalog
namespace_comma_separated=staging
table_prefix=t_stg__
table_suffix=__s
format=delta

[LOGGING]
type=standard
log_directory_name=logs
log_file_name=hf_log
default_log_level=50
"""


@contextmanager
def spark_and_project(feeds: dict[str, str]) -> Iterator[tuple[SparkSession, Path]]:
    """Yield a Spark session and a project folder that holds ``feeds`` (name to YAML text)."""

    with tempfile.TemporaryDirectory(prefix="handuflow_example_") as folder:
        home, before = Path(folder), Path.cwd()
        os.chdir(home)  # Spark keeps its warehouse in the current folder
        project = home / "project"
        (project / "feed_configuration").mkdir(parents=True)
        (project / "config.ini").write_text(CONFIG_INI, encoding="utf-8")
        for name, text in feeds.items():
            (project / "feed_configuration" / f"{name}.yml").write_text(text, encoding="utf-8")

        builder = (
            SparkSession.builder.master("local[2]")
            .appName("handu-flow example")
            .enableHiveSupport()
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            # Fewer, larger tasks: these tables have a handful of rows.
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "4")
            .config("spark.databricks.delta.snapshotPartitions", "2")
            .config("spark.ui.enabled", "false")
        )
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        for schema in ("raw", "curated", "staging"):
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        try:
            yield spark, project
        finally:
            spark.stop()
            os.chdir(before)
