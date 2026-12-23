"""Evidence probe for the QA area ``adversarial`` (not a test; run by hand).

Shows the to_json text and handu-flow's row_hash for the values behind the defects
NEW-adversarial-1/2/3/6/7 and C29, in one fresh Spark session. Usage:

    python probe_to_json.py <scratch_dir> <output_file>

It writes Delta tables only under <scratch_dir>.
"""

from __future__ import annotations

import datetime as dt
import shutil
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPO / "src"))


def main(scratch: Path, output: Path) -> None:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    from handuflow.data_flow_manager.load_strategy.base import _HASH_JSON_OPTIONS, row_hash

    shutil.rmtree(scratch, ignore_errors=True)
    scratch.mkdir(parents=True)
    builder = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.warehouse.dir", str(scratch / "wh"))
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    lines: list[str] = [f"pyspark {spark.version}"]

    def show(label: str, frame) -> None:  # type: ignore[no-untyped-def]
        cols = frame.columns
        ordered = sorted(cols)
        for row in frame.select(
            F.to_json(F.struct(*[F.col(c) for c in ordered]), _HASH_JSON_OPTIONS).alias("j"),
            row_hash(cols).alias("h"),
        ).collect():
            lines.append(f"{label}: to_json={row['j']} row_hash={row['h']}")

    def delta(name: str, sql: str):  # type: ignore[no-untyped-def]
        path = str(scratch / name)
        spark.sql(sql).write.format("delta").save(path)
        return spark.read.format("delta").load(path)

    lines.append("== NEW-adversarial-1: MAP with BINARY / ARRAY / STRUCT keys, same row read twice")
    for name, sql in {
        "binary": "SELECT 1 AS id, map(X'01', 1) AS m",
        "array": "SELECT 1 AS id, map(array('a', 'b'), 1) AS m",
        "struct": "SELECT 1 AS id, map(named_struct('x', 'p', 'y', 1), 1) AS m",
    }.items():
        frame = delta(f"mapkey_{name}", sql)
        show(f"{name} read 1", frame)
        show(f"{name} read 2", spark.read.format("delta").load(str(scratch / f"mapkey_{name}")))

    lines.append("== NEW-adversarial-2: distinct invalid UTF-8 strings (Spark compares them unequal)")
    frame = delta(
        "utf8",
        "SELECT 1 AS id, CAST(X'636166E9' AS STRING) AS s UNION ALL "
        "SELECT 1 AS id, CAST(X'636166E8' AS STRING) AS s",
    )
    show("latin1 bytes", frame.select("id", "s"))
    lines.append(
        "equal in Spark? "
        + str(spark.sql("SELECT CAST(X'636166E9' AS STRING) = CAST(X'636166E8' AS STRING)").first()[0])
    )

    lines.append("== C29: spark.sql.jsonGenerator.ignoreNullFields")
    nulls = spark.createDataFrame([(1, None)], "id INT, note STRING")
    show("default", nulls)
    spark.conf.set("spark.sql.jsonGenerator.ignoreNullFields", "false")
    show("ignoreNullFields=false", nulls)
    spark.conf.unset("spark.sql.jsonGenerator.ignoreNullFields")

    lines.append("== C29: map entry order")
    show("a,b", spark.sql("SELECT 1 AS id, map('a', 1, 'b', 2) AS m"))
    show("b,a", spark.sql("SELECT 1 AS id, map('b', 2, 'a', 1) AS m"))

    lines.append("== NEW-adversarial-3: spark.sql.legacy.timeParserPolicy and gap dates")
    dates = spark.createDataFrame(
        [(1, dt.date(1582, 10, 10)), (1, dt.date(1582, 10, 12))], "id INT, d DATE"
    )
    show("CORRECTED", dates)
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "LEGACY")
    show("LEGACY", dates)
    spark.conf.unset("spark.sql.legacy.timeParserPolicy")

    lines.append("== NEW-adversarial-6: EXCEPT ALL output for DOUBLE -0.0")
    neg = spark.createDataFrame([(2, -0.0)], "id INT, d DOUBLE")
    empty = spark.createDataFrame([(1, 1.0)], "id INT, d DOUBLE")
    lines.append(f"input  : {[repr(r['d']) for r in neg.collect()]}")
    lines.append(f"EXCEPT ALL: {[repr(r['d']) for r in neg.exceptAll(empty).collect()]}")

    lines.append("== NEW-adversarial-7: Delta STRING partition value ''")
    path = str(scratch / "part")
    spark.createDataFrame([(1, ""), (2, None)], "id INT, p STRING").write.format(
        "delta"
    ).partitionBy("p").save(path)
    lines.append(
        "read back: "
        + str(sorted((r["id"], r["p"]) for r in spark.read.format("delta").load(path).collect()))
    )

    output.write_text("\n".join(lines) + "\n", encoding="utf-8")
    spark.stop()


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
