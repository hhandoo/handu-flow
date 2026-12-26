---
title: "Delta Lake tutorial: bronze, silver, gold from YAML"
description: "Build a small bronze, silver and gold Delta Lake pipeline on local PySpark from YAML files: load, change, check, report and restore, step by step."
---

# Tutorial: a bronze, silver and gold Delta Lake pipeline from YAML

This tutorial builds a small layered (medallion) pipeline on your own computer with PySpark and
Delta Lake. You describe each table load in a YAML file, and
[handu-flow](../index.md), an open-source Python library, checks the data and runs the loads in
the right order. You need no cluster, no cloud account and no earlier knowledge of handu-flow.

You will load four tables, change the source, stop a bad value with a data quality check, open
the run report, and put all tables back to an earlier state.

```text
shop.customers -> bronze.customers -> silver.customers_history -+
                                                                +-> gold.sales_by_city
shop.orders ----> bronze.orders --------------------------------+
```

| Feed | Load type | What the target holds |
|---|---|---|
| `bronze_customers` | `INCREMENTAL_CDC` | the customers as they are now |
| `bronze_orders` | `APPEND_LOAD` | every order that was ever added |
| `silver_customers` | `SCD_TYPE_2` | the customers now and all earlier versions |
| `gold_sales_by_city` | `FULL_LOAD` | a small summary, written again when its inputs change |

A **feed** is one load: one source, one target. The layer names are only a habit; handu-flow
does not care what you call your schemas.

## 1. Install

You need Python 3.12 or newer (the commands below use 3.13) and Java 17 or 21. On Windows, use
WSL2.

```bash
mkdir shop_pipeline
cd shop_pipeline
python3.13 -m venv .venv
source .venv/bin/activate
pip install "handu-flow[spark]"
mkdir -p handuflow_dir/sql
mkdir -p handuflow_dir/feed_configuration/{bronze,silver,gold}
```

Stay in the folder `shop_pipeline` for the whole tutorial. All tables are stored in it.

## 2. Start Spark and create the source tables

Save this as `session.py`:

```python
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from handuflow import Orchestrator

builder = (
    SparkSession.builder.master("local[2]")
    .appName("shop_pipeline")
    .enableHiveSupport()
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "4")
    .config("spark.databricks.delta.snapshotPartitions", "2")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

hf = Orchestrator(spark, "handuflow_dir")

# Two queries this tutorial uses several times.
sales = "SELECT city, orders, amount FROM gold.sales_by_city ORDER BY city"
history = """
    SELECT customer_id, city, __x_is_current, __x_is_deleted, __x_valid_to IS NULL AS open
    FROM silver.customers_history ORDER BY customer_id, __x_valid_from
"""
```

`hf` is the object that runs your project; the folder `handuflow_dir` is filled in the next steps.
The three settings with small numbers keep Spark quick on tiny tables. Leave them out on a cluster.

The setting with `enableChangeDataFeed` gives every new Delta table a **change data feed**: a
record of which rows were inserted, updated and deleted. Three of the four load types read it
to load only what changed.

Start Python with this file, and keep the prompt open:

```bash
python -i session.py
```

The first start downloads the Delta Lake files. Paste all the Python blocks below at this prompt,
one at a time. After a block that ends with an indented line, press Enter
until the prompt `>>>` is back.

If you close the prompt, start it again with the same command: your tables are still there. Only
the names you made at the prompt, such as `result` (the outcome of the last run), are gone. Paste
the blocks that make them again.

Create the schemas and two source tables:

```python
for schema in ["shop", "staging", "bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

spark.sql("CREATE TABLE shop.customers (customer_id INT, name STRING, city STRING) USING delta")
spark.sql("""
    INSERT INTO shop.customers VALUES
    (1, 'Acorn Books', 'Lisbon'), (2, 'Birch Bakery', 'Milan'), (3, 'Cedar Cycles', 'Oslo')
""")

spark.sql("""
    CREATE TABLE shop.orders (order_id INT, customer_id INT, amount DECIMAL(10,2)) USING delta
""")
spark.sql("""
    INSERT INTO shop.orders VALUES
    (101, 1, 20.00), (102, 1, 35.50), (103, 2, 12.00), (104, 3, 80.00)
""")
```

For a source table that exists already, turn the feed on with
`ALTER TABLE ... SET TBLPROPERTIES (delta.enableChangeDataFeed = true)`.

## 3. Write config.ini

Create the files of this step and the next in a text editor. File names must be lower snake_case.

Save this as `handuflow_dir/config.ini`:

```ini
[DEFAULT]
system_name=ShopPipeline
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
default_log_level=30
```

handu-flow writes the rows of each load to a staging table first, then to the target in one
Delta commit. `[STAGING_LAYER]` says where those staging tables go.

handu-flow also prints its log at the prompt. Level `30` shows only warnings and errors, which suits
a tutorial. Use `20` for real work, so that the log files tell you what each run did.

## 4. Write the four feeds

### Bronze: customers as they are now

Save this as `handuflow_dir/feed_configuration/bronze/bronze_customers.yml`:

```yaml
feed_meta:
  unique_identifier: "bronze_customers"
  vacuum_hours: 168

load_details:
  type: "INCREMENTAL_CDC"

source:
  namespace: ["shop"]
  name: "customers"
  format: "delta"

target:
  namespace: ["bronze"]
  name: "customers"
  format: "delta"

feed_specs:
  primary_key: "customer_id"

data_quality_checks:
  - check_group_identifier: "customers_ids"
    description: "customer ids are present and unique"
    run_type: "PRE_LOAD"
    column: "customer_id"
    checks:
      - name: "null_check"
      - name: "duplicate_check"
  - check_group_identifier: "customers_city"
    description: "every customer has a city"
    run_type: "PRE_LOAD"
    column: "city"
    checks:
      - name: "null_check"
      - name: "not_blank_check"
```

A `PRE_LOAD` check reads the source before anything is loaded. If one fails, no feed loads.

### Bronze: every order

Save this as `handuflow_dir/feed_configuration/bronze/bronze_orders.yml`:

```yaml
feed_meta:
  unique_identifier: "bronze_orders"
  vacuum_hours: 168

load_details:
  type: "APPEND_LOAD"

source:
  namespace: ["shop"]
  name: "orders"
  format: "delta"

target:
  namespace: ["bronze"]
  name: "orders"
  format: "delta"

feed_specs:
  primary_key: "order_id"

data_quality_checks:
  - check_group_identifier: "orders_amount"
    description: "amounts are at least 0 and below 100000"
    run_type: "PRE_LOAD"
    column: "amount"
    checks:
      - name: "null_check"
      - name: "range_check"
        range: {from_inc: 0, to_exc: 100000}
```

### Silver: customers with history

Save this as `handuflow_dir/feed_configuration/silver/silver_customers.yml`:

```yaml
feed_meta:
  unique_identifier: "silver_customers"
  vacuum_hours: 168
  depends_on: ["bronze_customers"]

load_details:
  type: "SCD_TYPE_2"

source:
  namespace: ["bronze"]
  name: "customers"
  format: "delta"

target:
  namespace: ["silver"]
  name: "customers_history"
  format: "delta"

feed_specs:
  primary_key: "customer_id"
  enforce_schema:
    type: "struct"
    fields:
      - {name: "customer_id", type: "integer", nullable: false, metadata: {}}
      - {name: "name", type: "string", nullable: true, metadata: {}}
      - {name: "city", type: "string", nullable: true, metadata: {}}

data_quality_checks:
  - check_group_identifier: "history_ids"
    description: "customer ids are present in the history"
    run_type: "POST_LOAD"
    column: "customer_id"
    checks:
      - name: "null_check"
```

This feed reads a table that another feed writes. That needs two things:

- `depends_on`, so that it loads after the other feed;
- `enforce_schema` with the columns to take, because `bronze.customers` also has handu-flow's own
  columns, which must not be loaded as data.

Its check is `POST_LOAD`: it reads the target after the loads. A `PRE_LOAD` check would fail in
the first run, because `bronze.customers` does not exist yet.

### Gold: sales by city

Save this as `handuflow_dir/sql/sales_by_city.sql`:

```sql
SELECT COALESCE(c.city, '(customer deleted)') AS city,
       COUNT(*)      AS orders,
       SUM(o.amount) AS amount
FROM bronze.orders o
LEFT JOIN silver.customers_history c
  ON c.customer_id = o.customer_id AND c.__x_is_current
GROUP BY COALESCE(c.city, '(customer deleted)')
```

Save this as `handuflow_dir/feed_configuration/gold/gold_sales_by_city.yml`:

```yaml
feed_meta:
  unique_identifier: "gold_sales_by_city"
  vacuum_hours: 168
  depends_on: ["bronze_orders", "silver_customers"]

load_details:
  type: "FULL_LOAD"

source:
  namespace: ["silver"]
  name: "customers_history"
  format: "delta"

target:
  namespace: ["gold"]
  name: "sales_by_city"
  format: "delta"

feed_specs:
  primary_key: "city"
  custom_selection:
    enabled: true
    sql_file: "sql/sales_by_city.sql"

data_quality_checks:
  - check_group_identifier: "sales_city"
    description: "each city has one row"
    run_type: "POST_LOAD"
    column: "city"
    checks:
      - name: "null_check"
      - name: "duplicate_check"
```

Only a `FULL_LOAD` can use a query of your own. It **replaces** its target table, so never point it
at a table that something else fills.

## 5. First run

```python
result = hf.run()
print(result.success, result.stage, result.reason)
```

```text
True COMPLETED None
```

The run takes some seconds per feed, also for tiny tables. The outputs on this
page leave out what else appears at the prompt: log lines of handu-flow, progress bars of Spark,
lines such as `Deleted 0 files and directories` from Delta Lake, and the values Python itself shows
there, such as `DataFrame[]` after a `spark.sql(...)`. In later runs Spark may also print
`ERROR HiveAlterHandler: Failed to alter table gold.sales_by_city`. It did in our test runs too, and
the table still held the correct rows.

handu-flow checked all files, ran the `PRE_LOAD` checks, loaded the feeds in three waves (bronze,
silver, gold) and ran the `POST_LOAD` checks. Look at the result:

```python
spark.sql(sales).show()
```

```text
+------+------+------+
|  city|orders|amount|
+------+------+------+
|Lisbon|     2| 55.50|
| Milan|     1| 12.00|
|  Oslo|     1| 80.00|
+------+------+------+
```

## 6. Look at the metadata columns

Each target has your columns and some that start with `__x_`:

```python
spark.sql("""
    SELECT order_id, amount, left(__x_run_id, 8) AS run, __x_load_type, __x_source_version
    FROM bronze.orders ORDER BY order_id
""").show()
```

```text
+--------+------+--------+-------------+------------------+
|order_id|amount|     run|__x_load_type|__x_source_version|
+--------+------+--------+-------------+------------------+
|     101| 20.00|69455773|  APPEND_LOAD|                 1|
|     102| 35.50|69455773|  APPEND_LOAD|                 1|
|     103| 12.00|69455773|  APPEND_LOAD|                 1|
|     104| 80.00|69455773|  APPEND_LOAD|                 1|
+--------+------+--------+-------------+------------------+
```

They tell you which run loaded a row, and from which version of the source. Your run id will
differ. The history table has more: `__x_valid_from`, `__x_valid_to`, `__x_is_current` and
`__x_is_deleted`. All of them are explained in
[Metadata columns](../load-types.md#metadata-columns).

## 7. Change the source and run again

Add, change and delete a customer, and add two orders:

```python
spark.sql("INSERT INTO shop.customers VALUES (4, 'Dune Cafe', 'Porto')")
spark.sql("UPDATE shop.customers SET city = 'Rome' WHERE customer_id = 2")
spark.sql("DELETE FROM shop.customers WHERE customer_id = 3")
spark.sql("INSERT INTO shop.orders VALUES (105, 4, 60.00), (106, 2, 8.00)")

result = hf.run()
print(result.success, result.stage, result.reason)
```

```text
True COMPLETED None
```

`bronze.customers` now equals the source. The deleted customer 3 is gone:

```python
spark.sql("SELECT customer_id, name, city FROM bronze.customers ORDER BY customer_id").show()
```

```text
+-----------+------------+------+
|customer_id|        name|  city|
+-----------+------------+------+
|          1| Acorn Books|Lisbon|
|          2|Birch Bakery|  Rome|
|          4|   Dune Cafe| Porto|
+-----------+------------+------+
```

`silver.customers_history` kept the old city of customer 2 and the deleted customer 3:

```python
spark.sql(history).show()
```

```text
+-----------+------+--------------+--------------+-----+
|customer_id|  city|__x_is_current|__x_is_deleted| open|
+-----------+------+--------------+--------------+-----+
|          1|Lisbon|          true|         false| true|
|          2| Milan|         false|         false|false|
|          2|  Rome|          true|         false| true|
|          3|  Oslo|         false|          true|false|
|          4| Porto|          true|         false| true|
+-----------+------+--------------+--------------+-----+
```

And the summary follows:

```python
spark.sql(sales).show()
```

```text
+------------------+------+------+
|              city|orders|amount|
+------------------+------+------+
|(customer deleted)|     1| 80.00|
|            Lisbon|     2| 55.50|
|             Porto|     1| 60.00|
|              Rome|     2| 20.00|
+------------------+------+------+
```

## 8. Let a check stop bad data

Somebody saves an empty city for customer 2:

```python
spark.sql("UPDATE shop.customers SET city = '' WHERE customer_id = 2")

result = hf.run()
print(result.success, result.stage)
print(result.reason)
```

```text
False PRE_LOAD_CHECKS
[1] pre-load data quality check(s) failed, nothing was loaded.
```

The log lines at the prompt name the failed check. The JSON report of the run has it too:

```python
import json
from pathlib import Path

report = json.loads(Path(result.report_path).with_suffix(".json").read_text(encoding="utf-8"))
for feed in report["feeds"]:
    for check in feed["checks"]:
        if check["status"] == "failed":
            print(feed["id"], check["column"], check["name"], check["rows_failed"])
```

```text
bronze_customers city not_blank_check 1
```

`run()` does not raise an error for a failed check. It returns `success=False`, so a scheduled job
must look at it. The targets were not touched:

```python
spark.sql("SELECT customer_id, city FROM bronze.customers WHERE customer_id = 2").show()
```

```text
+-----------+----+
|customer_id|city|
+-----------+----+
|          2|Rome|
+-----------+----+
```

Correct the value where it is wrong, in the source, and run again:

```python
spark.sql("UPDATE shop.customers SET city = 'Turin' WHERE customer_id = 2")

result = hf.run()
print(result.success, result.stage, result.reason)
spark.sql(history).show()
```

```text
True COMPLETED None
+-----------+------+--------------+--------------+-----+
|customer_id|  city|__x_is_current|__x_is_deleted| open|
+-----------+------+--------------+--------------+-----+
|          1|Lisbon|          true|         false| true|
|          2| Milan|         false|         false|false|
|          2|  Rome|         false|         false|false|
|          2| Turin|          true|         false| true|
|          3|  Oslo|         false|          true|false|
|          4| Porto|          true|         false| true|
+-----------+------+--------------+--------------+-----+
```

The empty city never reached a target: of several changes to a key since the last load,
`INCREMENTAL_CDC` and `SCD_TYPE_2` take the last one.

Two cases need more care than an `UPDATE` of the source:

- **`APPEND_LOAD`** reads inserted rows only. A bad order that you insert and then correct is still
  appended as it was inserted. See [APPEND_LOAD](../load-types.md#append_load).
- **A `NULL` or duplicate key** that was saved in the source stays in its change feed. See
  [After a bad key](../load-types.md#after-a-bad-key).

## 9. Open the report

Every run writes a report, also one that a check stopped. Open the one of the last run:

```python
import webbrowser

webbrowser.open(Path(result.report_path).resolve().as_uri())
```

If no browser opens, print `result.report_path` and open that file yourself. The page shows the four
feeds as connected blocks with their checks and changed rows. Or read the JSON file beside it:

```python
report = json.loads(Path(result.report_path).with_suffix(".json").read_text(encoding="utf-8"))
for feed in report["feeds"]:
    load = feed["load"]
    counts = load["rows_inserted"], load["rows_updated"], load["rows_deleted"]
    print(feed["id"], feed["status"], *counts)
```

```text
bronze_customers loaded 0 1 0
bronze_orders unchanged 0 0 0
gold_sales_by_city loaded 4 0 0
silver_customers loaded 1 1 0
```

`bronze_orders` had nothing new, so no row was written. More: [Load report](../RUN_REPORT.md).

## 10. Go back to the first run

Each run that loaded every feed also recorded a **restore point**. The stopped run did not:

```python
points = hf.list_restore_points()  # newest first
print(len(points))
first = points[-1]
print(first.restore_point_id, first.failed_checks)
```

```text
3
HFRP-99ad2a83-abec-4588-8c45-b1bad70d533c 0
```

Put all four targets back to the state after the first run, together:

```python
restored = hf.restore(first.restore_point_id, initiated_by="tutorial")
print(restored.status, restored.runs_held)
spark.sql(sales).show()
```

```text
COMPLETED True
+------+------+------+
|  city|orders|amount|
+------+------+------+
|Lisbon|     2| 55.50|
| Milan|     1| 12.00|
|  Oslo|     1| 80.00|
+------+------+------+
```

The sources are not changed by this. So handu-flow holds all runs, because the next one would
load the same changes again at once:

```python
result = hf.run()
print(result.success, result.stage, result.error_code)
```

```text
False RESTORE_HOLD HF-RESTORE-001
```

This is the time to look at the tables and to correct the source. If you picked the wrong
restore point, `hf.undo_restore()` takes the restore back.
Here the source is fine, so release
the hold and run:

```python
print(hf.release_restore_hold(released_by="tutorial"))

result = hf.run()
print(result.success, result.stage, result.reason)
spark.sql(history).show()
spark.sql(sales).show()
```

```text
True
True COMPLETED None
+-----------+------+--------------+--------------+-----+
|customer_id|  city|__x_is_current|__x_is_deleted| open|
+-----------+------+--------------+--------------+-----+
|          1|Lisbon|          true|         false| true|
|          2| Milan|         false|         false|false|
|          2| Turin|          true|         false| true|
|          3|  Oslo|         false|          true|false|
|          4| Porto|          true|         false| true|
+-----------+------+--------------+--------------+-----+

+------------------+------+------+
|              city|orders|amount|
+------------------+------+------+
|(customer deleted)|     1| 80.00|
|            Lisbon|     2| 55.50|
|             Porto|     1| 60.00|
|             Turin|     2| 20.00|
+------------------+------+------+
```

The run loaded everything the source gained since the first run. The current values are the same as
before the restore, but customer 2 has no `Rome` version any more: `SCD_TYPE_2` keeps one version
per key **per run**, and this run saw both changes at once. A restore point is not a backup
either: with `vacuum_hours: 168` you can go back about 7 days. Read [System restore](../restore.md)
before you use it on real data.

## If something goes wrong

| You see | Reason |
|---|---|
| stage `VALIDATION` | A file has a mistake. The log lines and the report name the file and the key. |
| stage `LOAD_LEASE`, `HF-LOAD-023` | Another run, or one that was just killed, still holds the targets. The hold of a killed run ends by itself. |
| `HF-DISPATCH-002`, raised | A feed failed to load. The next two rows are usual causes. |
| `HF-LOAD-011` | The source table has no change data feed. |
| `HF-LOAD-015` | A feed reads another feed's target without `enforce_schema`. |
| table already exists | You ran step 2 twice. Leave the session and start again as below. |

To start from the beginning, leave Python with `exit()` and delete what Spark and handu-flow made:

```bash
rm -rf spark-warehouse metastore_db derby.log handuflow_dir/logs handuflow_dir/outbound
```

## Limits

handu-flow is tested on local Spark. Databricks, Unity Catalog, Spark Connect and cloud object
stores are not verified yet. Try it there with tables you can afford to lose.

## Next steps

- [User guide](../USER_GUIDE.md): from here to a scheduled load
- [Load types](../load-types.md) and [Configuration](../CONFIGURATION.md): the full rules
- [SCD Type 2](scd-type-2-delta-lake.md), [incremental loads](incremental-load-change-data-feed.md),
  [append-only loads](append-only-load.md) and
  [data quality checks](data-quality-checks.md) in depth
- [Feed recipes](feed-recipes.md), [scheduling and CI](scheduling-and-ci.md) and
  [operations](operations.md)
- [FAQ](../FAQ.md) and [Glossary](../GLOSSARY.md)
