---
title: "Install handu-flow with PySpark and Delta Lake"
description: "Install handu-flow from PyPI with or without PySpark and Delta Lake, build a Spark session with Delta enabled, and verify the setup."
---

# Installation

## Requirements

- Python 3.12 or newer (3.13 is what the releases are tested with most)
- Java 17 or 21 on `PATH` or in `JAVA_HOME` (Spark runs on the JVM)
- PySpark 4.1 or newer and delta-spark 4.5 or newer, both below 5 (installed by the `spark` extra)

## From PyPI

Local development or a self-managed Spark:

```bash
python3.13 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install "handu-flow[spark]"
```

A managed Spark runtime that already provides PySpark and Delta Lake:

```bash
pip install handu-flow
```

Importing `handuflow` without PySpark fails with a message naming the `spark` extra.

## Extras

| Extra | Installs |
|---|---|
| `spark` | `pyspark`, `delta-spark` |
| `test` | `spark` + `pytest`, `openpyxl` (test report) |
| `dev` | `test` + `ruff`, `mypy`, `build`, `twine`, `bandit`, `pip-audit` |
| `docs` | `mkdocs`, `mkdocs-material` |

## From a wheel or source

```bash
pip install "dist/handu_flow-<version>-py3-none-any.whl[spark]"
pip install "handu-flow[spark] @ git+https://github.com/hhandoo/handu-flow@main"
```

## Spark session

handu-flow uses the `SparkSession` you pass in. For Delta Lake on a local Spark:

```python
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder.master("local[*]")
    .enableHiveSupport()
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
```

The first start downloads the Delta jars from Maven Central.

On one computer, small loads can be slow because Spark plans for a cluster: each load ends with a
`VACUUM` that uses up to 10,000 tasks. For local work with small tables, add:

```python
    .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "4")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.databricks.delta.snapshotPartitions", "2")
```

## Windows

Spark on Windows needs Hadoop's `winutils.exe` and `hadoop.dll` (set `HADOOP_HOME` and
add its `bin` to `PATH`). Running under WSL2 avoids this.

## Verify

```bash
python -c "import handuflow; print(handuflow.__version__)"
```
