"""Child-process side of test_qa_adversarial_sessions.py (run as a script).

A second Spark JVM with a different JVM default time zone (the parent sets TZ), a different
session time zone, other shuffle settings and its own warehouse and Derby metastore under
the test's tmp_path. The parent's process never runs Spark on this Derby directory.

It registers the parent's source and targets by location (same database and table names),
rewrites the source identically (one overwrite commit), runs the SCD_TYPE_2,
INCREMENTAL_CDC and FULL_LOAD loads of the parent's feeds with run id ``child-run``, and
writes a JSON report. The parent checks the targets afterwards.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any


def _spark(root: Path) -> Any:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[1]")
        .appName("hf-qa-adversarial-child")
        .enableHiveSupport()
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.warehouse.dir", (root / "warehouse").as_uri())
        .config(
            "javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={root / 'metastore_db'};create=true",
        )
        .config("derby.system.home", str(root))
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.sql.session.timeZone", "America/Los_Angeles")
        .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "2")
        .config("spark.ui.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def main(args: dict[str, Any]) -> int:
    sys.path[:0] = [args["src_dir"], args["qa_dir"]]
    from hf_qa_helpers import World

    root = Path(args["root"])
    spark = _spark(root)
    report: dict[str, Any] = {
        "jvm_tz": spark.sparkContext._jvm.java.util.TimeZone.getDefault().getID(),
        "session_tz": spark.conf.get("spark.sql.session.timeZone"),
        "loads": {},
    }
    try:
        world = World(spark, tag=args["tag"])
        for name, path in args["tables"].items():
            database, table = name.split(".")
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
            spark.sql(f"CREATE TABLE {database}.{table} USING DELTA LOCATION '{path}'")
        source_path = args["tables"][world.src()]
        frame = spark.read.format("delta").load(source_path)
        frame.write.format("delta").mode("overwrite").save(source_path)
        for load_type, target in args["feeds"].items():
            result = world.load(load_type, run_id="child-run", target=target, feed_id=f"f_{target}")
            report["loads"][load_type] = {
                "success": result.success,
                "mode": result.load_mode,
                "inserted": result.records_inserted,
                "updated": result.records_updated,
                "deleted": result.records_deleted,
                "source_version": result.source_version,
            }
        report["ok"] = True
    except Exception as error:  # noqa: BLE001 - reported to the parent
        report["ok"] = False
        report["error"] = repr(error)[:2000]
    finally:
        Path(args["report"]).write_text(json.dumps(report), encoding="utf-8")
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(json.loads(sys.argv[1])))
