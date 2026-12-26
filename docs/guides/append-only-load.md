---
title: Append only new rows to a Delta table with PySpark
description: Load only the new rows of a Delta source into a target that keeps every row, with no timestamp filter and no duplicate rows after a crash or re-run.
---

# Append-only incremental load: only new rows to a Delta table

You have a Delta table that only grows, such as events, logs or payments, and each run should
append just the rows that are new, once each. [handu-flow](../index.md) is an open-source Python
library that does this on PySpark with a YAML file: it finds the new rows with Delta's Change
Data Feed instead of a "last timestamp" filter, and remembers how far it got.

This guide uses the load type `APPEND_LOAD`. All examples were run in this order on local Spark
4.3.0 with Delta Lake 4.5.0. The output is copied from that run, without the log lines of
handu-flow and Spark. Databricks, Unity Catalog, Spark Connect and cloud object stores are not
verified yet.

## Does it fit?

`APPEND_LOAD` looks at **inserted rows only**. Updates and deletes in the source are ignored on
purpose.

| Your source | Use |
|---|---|
| Only gets new rows, and a row never changes | `APPEND_LOAD` |
| Old rows are deleted to save space, and the target must keep them | `APPEND_LOAD` |
| Rows are updated or deleted, and the target must follow | [`INCREMENTAL_CDC`](incremental-load-change-data-feed.md) |
| Rows are updated, and you want to see the old values too | [`SCD_TYPE_2`](scd-type-2-delta-lake.md) |
| Is rewritten in full each time (overwrite) | `FULL_LOAD`, or `INCREMENTAL_CDC` with a unique key |
| Is not a Delta table | `FULL_LOAD` |

A common mistake is an event table where a row is "corrected" later with an `UPDATE`. A normal
`APPEND_LOAD` never brings the corrected value to the target. If that happens in your source, even
rarely, use `INCREMENTAL_CDC`.

A target belongs to one load type. Changing it later means loading the target again from the
start, so decide this first.

## The source table

The examples use this Spark session and a small table of events. Install handu-flow with
`pip install "handu-flow[spark]"` ([installation](../INSTALLATION.md)). The three partition
settings only make tiny tables on one computer faster; leave them out on a real cluster.

```python
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder.master("local[2]")
    .enableHiveSupport()
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.databricks.delta.snapshotPartitions", "2")
    .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "4")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
```

```sql
CREATE DATABASE raw;
CREATE DATABASE curated;
CREATE DATABASE staging;

CREATE TABLE raw.events (event_id INT, user_name STRING, action STRING, event_date DATE)
USING delta
TBLPROPERTIES (delta.enableChangeDataFeed = true);

INSERT INTO raw.events VALUES
  (1, 'asha', 'login',  DATE'2026-03-01'),
  (2, 'ben',  'login',  DATE'2026-03-01'),
  (3, 'asha', 'logout', DATE'2026-03-02');
```

For a table that exists already, turn the feed on with
`ALTER TABLE raw.events SET TBLPROPERTIES (delta.enableChangeDataFeed = true)` before the first
load.

## The project

`handuflow_dir/config.ini`:

```ini
[DEFAULT]
system_name=EventHub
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

`handuflow_dir/feed_configuration/events/events.yml`:

```yaml
feed_meta:
  unique_identifier: "events"
  vacuum_hours: 168

load_details:
  type: "APPEND_LOAD"

source:
  catalog:
  namespace: ["raw"]
  name: "events"
  format: "delta"

target:
  catalog:
  namespace: ["curated"]
  name: "events"
  format: "delta"

feed_specs:
  primary_key: "event_id"

data_quality_checks:
  - check_group_identifier: "events_source_ids"
    description: "event ids in the source are present and unique"
    run_type: "PRE_LOAD"
    column: "event_id"
    checks:
      - name: "null_check"
      - name: "duplicate_check"
  - check_group_identifier: "events_target_ids"
    description: "no event was appended twice"
    run_type: "POST_LOAD"
    column: "event_id"
    checks:
      - name: "duplicate_check"
```

- `primary_key` must be there, but `APPEND_LOAD` **does not match on it**. A row that was
  inserted into the source twice is appended twice. That is why this feed checks for duplicates
  in the source before the load and in the target after it.
- Each `duplicate_check` reads its whole column in every run. On a very large table, decide
  whether that is worth it.
- Do not create the target table yourself; the first load does.

## First load, next load

This function runs the project and prints what each feed did, from the
[load report](../RUN_REPORT.md) of the run:

```python
import json
from pathlib import Path

from handuflow import Orchestrator


def run_project():
    result = Orchestrator(spark, "handuflow_dir").run()
    if not result.success:
        print(f"stopped at {result.stage}: {result.reason}")
    report = json.loads(Path(result.report_path).with_suffix(".json").read_text(encoding="utf-8"))
    for feed in report["feeds"]:
        load = feed["load"]
        if load is None:
            print(f"{feed['id']}: not loaded")
        else:
            print(
                f"{feed['id']}: {load['mode']}, source version {load['source_version']}, "
                f"read {load['rows_read']}, inserted {load['rows_inserted']}"
            )


run_project()
```

```text
events: INITIAL, source version 1, read 3, inserted 3
```

The first load copied the whole table. Now two events arrive, and one of them is late: its date
is before the dates that were loaded already.

```sql
INSERT INTO raw.events VALUES (4, 'chen', 'login', DATE'2026-03-03');
INSERT INTO raw.events VALUES (5, 'ben', 'logout', DATE'2026-02-27');
```

```python
run_project()
spark.table("curated.events").select(
    "event_id", "user_name", "action", "event_date", "__x_source_version"
).orderBy("event_id").show()
```

```text
events: INCREMENTAL, source version 3, read 2, inserted 2
+--------+---------+------+----------+------------------+
|event_id|user_name|action|event_date|__x_source_version|
+--------+---------+------+----------+------------------+
|       1|     asha| login|2026-03-01|                 1|
|       2|      ben| login|2026-03-01|                 1|
|       3|     asha|logout|2026-03-02|                 1|
|       4|     chen| login|2026-03-03|                 2|
|       5|      ben|logout|2026-02-27|                 3|
+--------+---------+------+----------+------------------+
```

The late event is there. A filter such as `event_date > last loaded date` would have missed it.
handu-flow asks Delta which rows were inserted after the last loaded **table version**, so dates
in the data do not matter. `__x_source_version` is the source commit that brought the row (for
the first load, the version that was copied).

## Running again does not append twice

A run without new rows appends nothing. More important is a run that died after it had appended
the rows, but before it recorded that. You can imitate that state on a test table by setting the
recorded version back:

```sql
ALTER TABLE curated.events SET TBLPROPERTIES ('handuflow.sourceVersion' = '1');
```

```python
run_project()
print("rows:", spark.table("curated.events").count())
```

```text
events: INCREMENTAL, source version 3, read 0, inserted 0
rows: 5
```

The load saw that the target already holds rows from later source versions and appended nothing.
So after a crash, just run again ([how it works](../load-types.md#re-runs)).

## Updates and deletes are ignored

```sql
UPDATE raw.events SET action = 'signup' WHERE event_id = 4;
DELETE FROM raw.events WHERE event_id = 1;
INSERT INTO raw.events VALUES (6, 'dana', 'login', DATE'2026-03-04');
```

```python
run_project()
spark.table("curated.events").select("event_id", "user_name", "action").orderBy("event_id").show()
```

```text
events: INCREMENTAL, source version 6, read 4, inserted 1
+--------+---------+------+
|event_id|user_name|action|
+--------+---------+------+
|       1|     asha| login|
|       2|      ben| login|
|       3|     asha|logout|
|       4|     chen| login|
|       5|      ben|logout|
|       6|     dana| login|
+--------+---------+------+
```

Event 1 is still in the target, event 4 has its old action, and only event 6 was added. The run
succeeds, but the log has a warning, shown here without its time stamp. Look for it: it means that
the source is not append-only.

```text
WARNING - Feed events: source commits [4, 5] update or delete rows, so the source is not
append-only. APPEND_LOAD ignores updates and deletes; rows rewritten by an overwrite are appended
again.
```

Note one consequence. The target now holds a row the source no longer has. If you ever drop the
target and load it again, that row is lost. Keep a backup of an append-only target.

## Check that nothing is missing or doubled

**Doubled.** Count the ids. This is what the `POST_LOAD` check above does in every run:

```python
spark.sql("""
    SELECT event_id, count(*) AS times
    FROM curated.events GROUP BY event_id HAVING count(*) > 1
""").show()
```

```text
+--------+-----+
|event_id|times|
+--------+-----+
+--------+-----+
```

**Missing.** Every row of the source, at the version that was loaded, must be in the target:

```python
def loaded_version(target):
    rows = spark.sql(f"SHOW TBLPROPERTIES {target}").collect()
    return int({row["key"]: row["value"] for row in rows}["handuflow.sourceVersion"])


source = spark.read.option("versionAsOf", loaded_version("curated.events")).table("raw.events")
target = spark.table("curated.events").select(source.columns)
print("in the source, not in the target:")
source.exceptAll(target).orderBy("event_id").show()
print("in the target, not in the source:")
target.exceptAll(source).orderBy("event_id").show()
```

```text
in the source, not in the target:
+--------+---------+------+----------+
|event_id|user_name|action|event_date|
+--------+---------+------+----------+
|       4|     chen|signup|2026-03-03|
+--------+---------+------+----------+

in the target, not in the source:
+--------+---------+------+----------+
|event_id|user_name|action|event_date|
+--------+---------+------+----------+
|       1|     asha| login|2026-03-01|
|       4|     chen| login|2026-03-03|
+--------+---------+------+----------+
```

With a source that is really append-only, both lists are empty. Here they show exactly the
`UPDATE` and the `DELETE` from above, so this is also a good test of whether your source fits.

**When the source does change,** compare the target with the inserts in the change feed instead.
This works for the versions after the first load, as long as the source keeps its changes:

```python
first, last = 2, loaded_version("curated.events")
columns = ["event_id", "user_name", "action", "event_date"]
inserted = (
    spark.read.option("readChangeFeed", "true")
    .option("startingVersion", first)
    .option("endingVersion", last)
    .table("raw.events")
    .where("_change_type = 'insert'")
    .select(columns)
)
appended = (
    spark.table("curated.events")
    .where(f"__x_source_version BETWEEN {first} AND {last}")
    .select(columns)
)
print("inserted:", inserted.count(), "appended:", appended.count())
print("missing:", inserted.exceptAll(appended).count())
print("doubled or unknown:", appended.exceptAll(inserted).count())
```

```text
inserted: 3 appended: 3
missing: 0
doubled or unknown: 0
```

The counts can differ after a [restore](../restore.md) or a snapshot comparison (below), because
such a load does not follow the feed commit by commit. `exceptAll` cannot compare `MAP` or
`VARIANT` columns; leave them out.

## Pitfall: the producer sends a row twice

A producer that retries can insert the same event twice:

```sql
INSERT INTO raw.events VALUES (7, 'elif', 'login', DATE'2026-03-05');
INSERT INTO raw.events VALUES (7, 'elif', 'login', DATE'2026-03-05');
```

```python
run_project()
```

```text
stopped at PRE_LOAD_CHECKS: [1] pre-load data quality check(s) failed, nothing was loaded.
events: not loaded
```

The `PRE_LOAD` check stopped the run, and nothing was loaded. You correct the source:

```sql
DELETE FROM raw.events WHERE event_id = 7;
INSERT INTO raw.events VALUES (7, 'elif', 'login', DATE'2026-03-05');
```

**Do not simply run again now.** The source has one row, so the check passes, but the change feed
still holds all three inserts, and `APPEND_LOAD` ignores the delete. Event 7 would arrive three
times. Tell the next load to compare the source now with the source at the last load instead:

```sql
ALTER TABLE curated.events
SET TBLPROPERTIES ('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON');
```

```python
run_project()
print("event 7:", spark.table("curated.events").where("event_id = 7").count())
```

```text
events: SNAPSHOT_COMPARISON, source version 10, read 11, inserted 1
event 7: 1
```

The load removes the property afterwards. One thing to know first: a comparison cannot tell an
updated row from a new one, so it also appends the new version of each row that was **updated**
in the source since the last load.

## Pitfall: the source is overwritten

An overwrite deletes every row and inserts every row, even if most are the same. For
`APPEND_LOAD` they are all new:

```sql
INSERT OVERWRITE raw.events VALUES
  (2, 'ben',  'login',  DATE'2026-03-01'),
  (3, 'asha', 'logout', DATE'2026-03-02'),
  (8, 'finn', 'login',  DATE'2026-03-06');
```

```python
run_project()
```

```text
stopped at POST_LOAD_CHECKS: [1] post-load data quality check(s) failed, the loads are not undone.
events: INCREMENTAL, source version 11, read 9, inserted 3
```

Events 2 and 3 are now in the target twice. The `POST_LOAD` check reports it, but it runs after
the load, so the rows are there. A [restore point](../restore.md) takes them back. Then let the
next load compare, so that it appends only event 8:

```python
hf = Orchestrator(spark, "handuflow_dir")
good = next(point for point in hf.list_restore_points() if not point.failed_checks)
print(hf.restore(good.restore_point_id).status)
spark.sql("""
    ALTER TABLE curated.events
    SET TBLPROPERTIES ('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')
""")
hf.release_restore_hold()

run_project()
spark.table("curated.events").select("event_id", "user_name", "action").orderBy("event_id").show()
```

```text
COMPLETED
events: SNAPSHOT_COMPARISON, source version 11, read 9, inserted 1
+--------+---------+------+
|event_id|user_name|action|
+--------+---------+------+
|       1|     asha| login|
|       2|      ben| login|
|       3|     asha|logout|
|       4|     chen| login|
|       5|      ben|logout|
|       6|     dana| login|
|       7|     elif| login|
|       8|     finn| login|
+--------+---------+------+
```

A restore puts back **every** target of the project, not only this one. If overwrites are normal
for your source, do not repair this each time: choose another load type. The same trap waits when
the source is the target of a `FULL_LOAD` feed, because each reload is an overwrite.

## Other things to plan for

- **Pauses.** Delta refuses to read changes older than the source's
  `delta.deletedFileRetentionDuration`, 7 days unless you set it. Raise it before a longer pause.
  [How to size it](incremental-load-change-data-feed.md#retention-the-pitfall-to-plan-for) is the
  same for both load types. If the load stops with `HF-LOAD-012`, **do not drop the target**:
  rows that the source has deleted would be lost.
- **New columns** are added to the target, and older rows have `NULL` there. A changed column
  type stops the load ([rules](../load-types.md#schema-changes-in-the-source)).
- **Corrections in the target.** Let only handu-flow write the target, and send a correction as a
  new event, not as an `UPDATE` in the source.
- **Growth.** The target never gets smaller by itself. `partition_columns` and
  `optimize_command` are in the [configuration reference](../CONFIGURATION.md#feed_specs).
- **Very old timestamps** (before 1900) and text that is not valid UTF-8 cost extra reads
  ([why](../load-types.md#values-the-change-feed-alters)).

Next: [data quality checks](data-quality-checks.md), [scheduling](scheduling-and-ci.md),
[the exact rules of `APPEND_LOAD`](../load-types.md#append_load).
