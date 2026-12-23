"""Tiny end-to-end check of an INSTALLED handu-flow (QA packaging area).

    python hf_qa_packaging_e2e.py <workdir>

Run with the interpreter of a clean venv, from a directory outside the repository, so
``import handuflow`` resolves to site-packages. Creates its own warehouse and Derby
metastore under <workdir>, writes a real project directory (config.ini + two feeds:
FULL_LOAD and INCREMENTAL_CDC), runs Orchestrator.run() three times (initial, after
insert/update/delete, unchanged) and checks the targets with an independent oracle:
plain Python over the source read with Delta time travel. Prints one JSON line
``E2E_RESULT {...}`` and exits 0 only when every check passed.
"""

from __future__ import annotations

import importlib.metadata as md
import json
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

workdir = Path(sys.argv[1]).resolve()
workdir.mkdir(parents=True, exist_ok=True)
failures: list[str] = []
info: dict[str, object] = {}


def check(condition: bool, message: str) -> None:
    if not condition:
        failures.append(message)


import handuflow  # noqa: E402
from delta import configure_spark_with_delta_pip  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from handuflow import Orchestrator  # noqa: E402

info["handuflow_file"] = handuflow.__file__
info["handuflow_version"] = handuflow.__version__
info["dist_version"] = md.version("handu-flow")
info["pyspark"] = md.version("pyspark")
info["delta_spark"] = md.version("delta-spark")
info["python"] = sys.version.split()[0]
info["java"] = subprocess.run(
    ["java", "-version"], capture_output=True, text=True
).stderr.splitlines()[-3:]
check("site-packages" in Path(handuflow.__file__).parts, "handuflow not from site-packages")
check(handuflow.__version__ == info["dist_version"], "__version__ != dist metadata version")

builder = (
    SparkSession.builder.master("local[2]")
    .appName("hf-qa-packaging-e2e")
    .enableHiveSupport()
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.warehouse.dir", (workdir / "warehouse").as_uri())
    .config(
        "javax.jdo.option.ConnectionURL",
        f"jdbc:derby:;databaseName={workdir / 'metastore_db'};create=true",
    )
    .config("derby.system.home", str(workdir))
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.enabled", "false")
    .config("spark.ui.showConsoleProgress", "false")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
info["spark_runtime_version"] = spark.version

SRC, TGT, STG = "e2e_src", "e2e_tgt", "e2e_stg"
for db in (SRC, TGT, STG):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
SCHEMA = "id INT, name STRING, amount DECIMAL(10,2)"
spark.sql(
    f"CREATE TABLE {SRC}.src ({SCHEMA}) USING DELTA "
    "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
)
spark.sql(f"INSERT INTO {SRC}.src VALUES (1,'a',1.10),(2,'b',2.20),(3,'c',NULL),(5,NULL,5.50)")

project = workdir / "project"
(project / "feed_configuration").mkdir(parents=True, exist_ok=True)
(project / "config.ini").write_text(
    "[DEFAULT]\nsystem_name=HFQAPKG\nenvironment=qa\n\n"
    f"[STAGING_LAYER]\ncatalog=spark_catalog\nnamespace_comma_separated={STG}\n"
    "table_prefix=t_stg__\ntable_suffix=__qa\nformat=delta\n\n"
    "[LOGGING]\ntype=standard\nlog_directory_name=logs\nlog_file_name=hf_qa\n"
    "default_log_level=20\nlog_retention_days=7\n",
    encoding="utf-8",
)


def feed(feed_id: str, load_type: str, target: str) -> str:
    return f"""feed_meta:
  unique_identifier: "{feed_id}"
  vacuum_hours: 168
load_details:
  type: "{load_type}"
source:
  catalog:
  namespace: ["{SRC}"]
  name: "src"
  format: "delta"
target:
  catalog:
  namespace: ["{TGT}"]
  name: "{target}"
  format: "delta"
feed_specs:
  primary_key: "id"
data_quality_checks:
  - check_group_identifier: "{feed_id}_post"
    description: "no NULL keys"
    run_type: "POST_LOAD"
    column: "id"
    checks:
      - name: "null_check"
"""


(project / "feed_configuration" / "full.yml").write_text(
    feed("f_full", "FULL_LOAD", "t_full"), encoding="utf-8"
)
(project / "feed_configuration" / "cdc.yml").write_text(
    feed("f_cdc", "INCREMENTAL_CDC", "t_cdc"), encoding="utf-8"
)

BUSINESS = ["id", "name", "amount"]


def rows(sql: str) -> list[tuple]:
    return [tuple(r[c] for c in BUSINESS) for r in spark.sql(sql).collect()]


def latest(table: str) -> int:
    return int(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]["version"])


def prop(table: str, key: str) -> str | None:
    found = [r for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect() if r["key"] == key]
    return found[0]["value"] if found else None


def ops(table: str) -> list[str]:
    return [
        r["operation"]
        for r in sorted(spark.sql(f"DESCRIBE HISTORY {table}").collect(), key=lambda r: r[0])
    ]


def run(label: str) -> None:
    result = Orchestrator(spark, str(project)).run()
    check(bool(result.success), f"{label}: run failed: {result}")
    version = latest(f"{SRC}.src")
    expected = Counter(rows(f"SELECT * FROM {SRC}.src VERSION AS OF {version}"))
    for target, load_type in (("t_full", "FULL_LOAD"), ("t_cdc", "INCREMENTAL_CDC")):
        table = f"{TGT}.{target}"
        actual = Counter(rows(f"SELECT * FROM {table}"))
        check(actual == expected, f"{label}: {table} rows {actual} != source@{version} {expected}")
        check(
            prop(table, "handuflow.sourceVersion") == str(version),
            f"{label}: {table} sourceVersion {prop(table, 'handuflow.sourceVersion')} != {version}",
        )
        check(prop(table, "handuflow.loadType") == load_type, f"{label}: {table} loadType")
        cols = spark.table(table).columns
        for meta in (
            "__x_run_id",
            "__x_row_hash",
            "__x_load_type",
            "__x_ingestion_date",
            "__x_source_version",
        ):
            check(meta in cols, f"{label}: {table} lacks {meta}")
        check("__x_change" not in cols, f"{label}: {table} has __x_change")
        hashes = [r["__x_row_hash"] for r in spark.table(table).collect()]
        check(
            all(isinstance(h, str) and re.fullmatch(r"[0-9a-f]{64}", h) for h in hashes),
            f"{label}: {table} row hash not SHA-256 hex",
        )
        check(len(set(hashes)) == len(hashes), f"{label}: {table} duplicate row hashes")
        types = dict(spark.table(table).dtypes)
        check(
            types.get("id") == "int"
            and types.get("name") == "string"
            and types.get("amount") == "decimal(10,2)",
            f"{label}: {table} types {types}",
        )
    info[f"{label}_full_ops"] = ops(f"{TGT}.t_full")
    info[f"{label}_cdc_ops"] = ops(f"{TGT}.t_cdc")


run("initial")
spark.sql(f"UPDATE {SRC}.src SET name = 'B', amount = 22.00 WHERE id = 2")
spark.sql(f"DELETE FROM {SRC}.src WHERE id = 3")
spark.sql(f"INSERT INTO {SRC}.src VALUES (4,'d',4.40)")
run("incremental")
cdc_ops_before = list(info["incremental_cdc_ops"])  # type: ignore[arg-type]
# load-types.md step 6: the target is loaded "in a single Delta commit: ... one MERGE";
# step 7 records progress (SET TBLPROPERTIES); VACUUM is maintenance.
NON_DATA = {"SET TBLPROPERTIES", "VACUUM START", "VACUUM END"}
new_ops = cdc_ops_before[len(info["initial_cdc_ops"]) :]  # type: ignore[arg-type]
check(
    [op for op in new_ops if op not in NON_DATA] == ["MERGE"],
    f"incremental CDC load is not exactly one MERGE data commit: {new_ops}",
)
run("unchanged")
check(
    info["unchanged_cdc_ops"] == cdc_ops_before,
    f"unchanged source wrote to the CDC target: {info['unchanged_cdc_ops']}",
)
spark.stop()
info["failures"] = failures
print("E2E_RESULT " + json.dumps(info, default=str))
sys.exit(1 if failures else 0)
