---
title: Incremental load with Delta Change Data Feed in PySpark
description: Load only inserts, updates and deletes from one Delta table to another with the Change Data Feed, one YAML file, and safe re-runs after a crash.
---

# Incremental load with the Delta Lake Change Data Feed

You have a large Delta table that changes in place, and you want a second Delta table to follow
it, with updates and deletes, without copying everything each time.
[handu-flow](../index.md) is an open-source Python library that does this on PySpark: you
describe the load in a YAML file, and it reads Delta's Change Data Feed, merges the changes and
remembers how far it got.

This guide uses the load type `INCREMENTAL_CDC`. After each load the target holds the current
state of the source. Two related needs have their own guides:

- keep the old versions of each row: [SCD Type 2](scd-type-2-delta-lake.md);
- the source only ever gets new rows: [append-only load](append-only-load.md).

All examples were run in this order on local Spark 4.3.0 with Delta Lake 4.5.0. The output is
copied from that run, without the log lines of handu-flow and Spark. Databricks, Unity Catalog,
Spark Connect and cloud object stores are not verified yet.

## What you need

- Python 3.12 or newer and Java 17 or 21, then `pip install "handu-flow[spark]"`
  ([installation](../INSTALLATION.md)).
- A source that is a **Delta table**. For Parquet, JDBC or a view there is no change feed.
- A **key** that is unique in the source and never `NULL`: one column, or several with
  `composite_key`.

## 1. Turn on the Change Data Feed

The examples need a Spark session with Delta, and a small source table. The three partition
settings only make tiny tables on one computer faster; leave them out on a real cluster:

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

CREATE TABLE raw.customers (customer_id INT, name STRING, city STRING) USING delta;

INSERT INTO raw.customers VALUES
  (1, 'Asha', 'Pune'), (2, 'Ben', 'Leeds'), (3, 'Chen', 'Wuhan'), (4, 'Dana', 'Oslo');
```

Now turn on the feed. This works for a new table and for one that already has rows:

```sql
ALTER TABLE raw.customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
```

Delta records row changes **from this commit on**, not for the past. That is no problem here: the
first load reads the whole table, and only later loads read the feed. Turn it on before the first
load, because without it the load stops with `HF-LOAD-011`.

## 2. Describe the load

A project is one folder:

```text
handuflow_dir/
├── config.ini
└── feed_configuration/
    └── customers/
        └── customers.yml
```

`handuflow_dir/config.ini` names the project and the place for staging tables:

```ini
[DEFAULT]
system_name=CustomerHub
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

One file describes one source and one target. This is
`handuflow_dir/feed_configuration/customers/customers.yml`:

```yaml
feed_meta:
  unique_identifier: "customers"
  vacuum_hours: 168

load_details:
  type: "INCREMENTAL_CDC"

source:
  catalog:
  namespace: ["raw"]
  name: "customers"
  format: "delta"

target:
  catalog:
  namespace: ["curated"]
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
```

- `primary_key` is the column the `MERGE` matches on. If the key has more columns, add
  `composite_key: ["order_id", "line"]`; it is then used instead of `primary_key`.
- The two checks stop the run before anything is loaded when the [key is bad](#bad-keys).
- Do not create the target table. The first load does, and it refuses a table that something
  else made.

`default_log_level=30` logs only warnings and errors; `20` logs every step. All keys:
[configuration reference](../CONFIGURATION.md#feed-yaml).

## 3. The first load

This small function runs the project and prints what each feed did, from the
[load report](../RUN_REPORT.md) of the run:

```python
import json
from pathlib import Path

from handuflow import Orchestrator


def run_project():
    result = Orchestrator(spark, "handuflow_dir").run()
    if not result.success:
        print(f"stopped at {result.stage}: {result.reason}")
        return
    report = json.loads(Path(result.report_path).with_suffix(".json").read_text(encoding="utf-8"))
    for feed in report["feeds"]:
        load = feed["load"]
        print(
            f"{feed['id']}: {load['mode']}, source version {load['source_version']}, "
            f"read {load['rows_read']}, inserted {load['rows_inserted']}, "
            f"updated {load['rows_updated']}, deleted {load['rows_deleted']}"
        )


run_project()
```

```text
customers: INITIAL, source version 2, read 4, inserted 4, updated 0, deleted 0
```

`INITIAL` means that the whole source was read. Run it again without a change in the source, and
no row is written:

```python
run_project()
```

```text
customers: UNCHANGED, source version 2, read 0, inserted 0, updated 0, deleted 0
```

## 4. The next loads read only the changes

Now the source changes. Customer 2 moves twice, customer 3 is deleted, customer 5 is new:

```sql
UPDATE raw.customers SET city = 'York' WHERE customer_id = 2;
UPDATE raw.customers SET city = 'Bath' WHERE customer_id = 2;
DELETE FROM raw.customers WHERE customer_id = 3;
INSERT INTO raw.customers VALUES (5, 'Elif', 'Izmir');
```

This is what Delta recorded, and what the load will read. You do not need this query for the
load; it is useful when you want to know why a row changed:

```python
spark.sql("""
    SELECT _commit_version, _change_type, customer_id, name, city
    FROM table_changes('raw.customers', 3)
    ORDER BY _commit_version, customer_id, _change_type DESC
""").show()
```

```text
+---------------+----------------+-----------+----+-----+
|_commit_version|    _change_type|customer_id|name| city|
+---------------+----------------+-----------+----+-----+
|              3| update_preimage|          2| Ben|Leeds|
|              3|update_postimage|          2| Ben| York|
|              4| update_preimage|          2| Ben| York|
|              4|update_postimage|          2| Ben| Bath|
|              5|          delete|          3|Chen|Wuhan|
|              6|          insert|          5|Elif|Izmir|
+---------------+----------------+-----------+----+-----+
```

```python
run_project()
spark.table("curated.customers").select(
    "customer_id", "name", "city", "__x_load_type", "__x_source_version"
).orderBy("customer_id").show()
```

```text
customers: INCREMENTAL, source version 6, read 6, inserted 1, updated 1, deleted 1
+-----------+----+-----+---------------+------------------+
|customer_id|name| city|  __x_load_type|__x_source_version|
+-----------+----+-----+---------------+------------------+
|          1|Asha| Pune|INCREMENTAL_CDC|                 2|
|          2| Ben| Bath|INCREMENTAL_CDC|                 4|
|          4|Dana| Oslo|INCREMENTAL_CDC|                 2|
|          5|Elif|Izmir|INCREMENTAL_CDC|                 6|
+-----------+----+-----+---------------+------------------+
```

Six change rows became three changes, one per key. The two moves of customer 2 are one update to
the last value. If you need each step in between, this load type does not keep it.

The load wrote the changes to a staging table first and then applied them with one `MERGE`, so
readers see the target before or after the load, never half of it. The columns that start with
`__x_` are handu-flow's own ([metadata columns](../load-types.md#metadata-columns)):
`__x_source_version` is the source commit a row came from. Rows that did not change keep their
old values.

## Where the progress is stored

There is no separate state table to look after. The target itself records the last source version
it holds, as a table property:

```python
def loaded_version(target):
    rows = spark.sql(f"SHOW TBLPROPERTIES {target}").collect()
    return int({row["key"]: row["value"] for row in rows}["handuflow.sourceVersion"])


print("loaded:", loaded_version("curated.customers"))
print("source:", spark.sql("DESCRIBE HISTORY raw.customers LIMIT 1").first()["version"])
```

```text
loaded: 6
source: 6
```

The next load reads the versions after `loaded`, up to the version the source has when the run
starts. Commits that arrive during the run wait for the next one. Because versions are counted
and not timestamps, you need no "last modified" column, and a row that arrives late is not missed.

Do not change or copy this property by hand on a real table.

## Running again after a crash

The rows and the progress are two commits. If the process dies between them, the target already
has the new rows but still names the old version. The next run then reads the same changes a
second time. You can imitate that state on a test table by setting the version back:

```sql
ALTER TABLE curated.customers SET TBLPROPERTIES ('handuflow.sourceVersion' = '2');
```

```python
run_project()
print("loaded:", loaded_version("curated.customers"))
print("rows:", spark.table("curated.customers").count())
```

```text
customers: INCREMENTAL, source version 6, read 6, inserted 0, updated 0, deleted 0
loaded: 6
rows: 4
```

The changes were read again, but nothing was written twice: a row with the same content is left
alone, and deleting a key that is gone does nothing. If the process dies earlier, the target is
simply unchanged. In both cases the answer is the same: **run it again**.

A killed run can leave its lease on the target. The next run then stops with `HF-LOAD-023` until
the lease expires. See [overlapping runs](../load-types.md#overlapping-runs) for the times and for
how to end it sooner, and [re-runs](../load-types.md#re-runs) for the other load types.

## Check that the target equals the source

Compare the two tables at the version that was loaded, in both directions. Do not compare with
the latest source, which may already have moved on:

```python
def differences(source, target):
    version = loaded_version(target)
    expected = spark.read.option("versionAsOf", version).table(source)
    actual = spark.table(target).select(expected.columns)
    missing = expected.exceptAll(actual).count()
    unexpected = actual.exceptAll(expected).count()
    return f"version {version}: {missing} missing, {unexpected} unexpected"


print(differences("raw.customers", "curated.customers"))
```

```text
version 6: 0 missing, 0 unexpected
```

Both numbers must be 0. A row with one different value counts once on each side. `exceptAll`
also counts repeated rows, which a plain `EXCEPT` would hide. Three limits:

- It reads both tables in full, so run it now and then on a large table, not after each load.
- It cannot compare `MAP` or `VARIANT` columns. Leave them out of the column list.
- If you use `enforce_schema`, compare only its columns, cast to the same types.

## When the source gets new columns

A new column is added to the target by the next load:

```sql
ALTER TABLE raw.customers ADD COLUMNS (email STRING);
UPDATE raw.customers SET email = 'asha@example.com' WHERE customer_id = 1;
```

```python
run_project()
spark.table("curated.customers").select("customer_id", "name", "city", "email").orderBy(
    "customer_id"
).show()
print(differences("raw.customers", "curated.customers"))
```

```text
customers: INCREMENTAL, source version 8, read 2, inserted 0, updated 1, deleted 0
+-----------+----+-----+----------------+
|customer_id|name| city|           email|
+-----------+----+-----+----------------+
|          1|Asha| Pune|asha@example.com|
|          2| Ben| Bath|            NULL|
|          4|Dana| Oslo|            NULL|
|          5|Elif|Izmir|            NULL|
+-----------+----+-----+----------------+

version 8: 0 missing, 0 unexpected
```

| Change in the source | What the next load does |
|---|---|
| Column added | Adds it to the target. Rows that did not change have `NULL`, as in the source |
| Column removed | Keeps it in the target. Rows loaded from then on have `NULL` there |
| Column type changed | Stops with `HF-LOAD-019`, nothing is written to the target |
| Column renamed, or dropped and added again | Stops with `HF-LOAD-019`, nothing is written to the target |

After a type change you can drop an `INCREMENTAL_CDC` target and run again, since it holds only the
current state. `VARCHAR` columns that got longer are followed. If you want the target to have fixed
columns whatever the source does, list them in
[`enforce_schema`](../CONFIGURATION.md#feed_specs). The full rules, and what to do after a stop,
are in [schema changes in the source](../load-types.md#schema-changes-in-the-source).

## Retention: the pitfall to plan for

The feed is not kept for ever. Three things end it:

1. **Age.** Delta refuses to read a version whose commit is older than the source's
   `delta.deletedFileRetentionDuration`. That is 7 days unless you set it, and it holds even
   when no file was removed.
2. **`VACUUM`** on the source removes the files of old changes. After that they are really gone.
3. **Log clean-up.** Delta also deletes old entries of the source's table log, without any
   `VACUUM`, once they are older than `delta.logRetentionDuration` (30 days unless you set it).
   Those changes are gone too.

So a feed that pauses for more than a week can fail on its next run. To show it without waiting,
we give the test table a retention of one second. **Never do that to a real table**:

```sql
ALTER TABLE raw.customers SET TBLPROPERTIES (
  'delta.deletedFileRetentionDuration' = 'interval 1 seconds');
UPDATE raw.customers SET city = 'Nice' WHERE customer_id = 4;
UPDATE raw.customers SET city = 'Lyon' WHERE customer_id = 4;
```

```python
import textwrap
import time

from handuflow import HanduflowError


def run_and_show_error():
    try:
        run_project()
    except HanduflowError as error:
        cause = error.__cause__
        text = textwrap.shorten(cause.context.get("reason") or cause.message, width=190)
        print(cause.code)
        print(textwrap.fill(text, width=96))


time.sleep(5)
run_and_show_error()
```

```text
HF-LOAD-012
Delta refuses to read a source version older than the source's
delta.deletedFileRetentionDuration (7 days unless set); a snapshot comparison needs such a
version too. Do not drop the [...]
```

Nothing was written, and nothing is lost yet as long as neither `VACUUM` nor the log clean-up has
removed the changes. Do not drop the target. Raise the retention of the **source** and run again:

```sql
ALTER TABLE raw.customers SET TBLPROPERTIES (
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.deletedFileRetentionDuration' = 'interval 30 days');
```

```python
run_and_show_error()
print(differences("raw.customers", "curated.customers"))
```

```text
customers: INCREMENTAL, source version 12, read 4, inserted 0, updated 1, deleted 0
version 12: 0 missing, 0 unexpected
```

### How long should it be?

Add up:

- the longest time the feed may stand still: a holiday, a broken cluster, a feature freeze;
- the time you need to notice a failure and correct it;
- the number of days you want to be able to go back with a [restore](../restore.md), because the
  run after a restore reads the changes since the restore point again.

A feed that may stand still for 10 days, with 4 days for repair and 7 days for a restore, needs
21 days. Round up, to 30 days for example. A longer time costs storage: Delta keeps the replaced
files and the change files that long.

- `delta.logRetentionDuration` must be at least as long as `delta.deletedFileRetentionDuration`.
  Set both in one command, and do not lower one that is already higher.
- `vacuum_hours` in the feed file is the retention of the **target**, not of the source.
- If the source is the target of another handu-flow feed, raise `vacuum_hours` of **that** feed.
  Each of its loads sets the property again.
- If another team owns the source, agree on the number with them, and on who runs `VACUUM`.

To see how close you are, look in `DESCRIBE HISTORY raw.customers` for the first commit after the
last loaded version. The property has to be longer than the age of that commit. A snapshot
comparison (next section) also reads the last loaded version itself. That one can be old even when
the feed runs every day, if the source rarely changes. More:
[source versions older than the retention][retention].

[retention]: ../load-types.md#source-versions-older-than-the-retention

## When the changes are really gone

Changes can also be missing because someone turned the feed off for a while:

```sql
ALTER TABLE raw.customers SET TBLPROPERTIES (delta.enableChangeDataFeed = false);
UPDATE raw.customers SET city = 'Bergen' WHERE customer_id = 4;
ALTER TABLE raw.customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
```

```python
run_and_show_error()
```

```text
HF-LOAD-012
The source's change data for the versions to load does not exist (vacuumed, recorded before the
change feed was enabled, or not readable across a schema change), or Delta refuses to [...]
```

Tell the next load to compare the source with the target instead of reading the feed:

```sql
ALTER TABLE curated.customers
SET TBLPROPERTIES ('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON');
```

```python
run_project()
print(differences("raw.customers", "curated.customers"))
```

```text
customers: SNAPSHOT_COMPARISON, source version 15, read 8, inserted 0, updated 1, deleted 0
version 15: 0 missing, 0 unexpected
```

The load removes the property when it has succeeded, and the next one reads the feed again. This
needs the source as it was at the last loaded version. If that is gone too, drop the
target and run again: an `INCREMENTAL_CDC` target holds only the current state, so the first load
builds all of it anew. That is **not** true for append-only and SCD Type 2 targets, which would
lose rows or history ([details](../load-types.md#recovering-from-change_feed_unavailable)).

## Bad keys

A `NULL` or a duplicate in the key stops the run, because a merge on such a key has no single
right answer. With the `PRE_LOAD` checks above, nothing is loaded and you can correct the source.
For a `NULL` key that is not enough, because the bad commit is still in the feed:

```sql
INSERT INTO raw.customers VALUES (NULL, 'Femi', 'Lagos', NULL);
UPDATE raw.customers SET customer_id = 6 WHERE customer_id IS NULL;
```

```python
run_and_show_error()
```

```text
HF-LOAD-017
A key column of the change set holds a null.
```

Here too, let the next load compare the tables:

```sql
ALTER TABLE curated.customers
SET TBLPROPERTIES ('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON');
```

```python
run_and_show_error()
print(differences("raw.customers", "curated.customers"))
```

```text
customers: SNAPSHOT_COMPARISON, source version 17, read 9, inserted 1, updated 0, deleted 0
version 17: 0 missing, 0 unexpected
```

The same goes for one commit that inserted a key twice: the load stops with `HF-LOAD-018` until you
set the property. If the second row came in a commit of its own, correcting the source and running
again was enough in our test. More: [after a bad key](../load-types.md#after-a-bad-key).

## Checklist

- The source is a Delta table with `delta.enableChangeDataFeed = true`, and nobody turns it off.
- The key is unique and never `NULL`, and a `PRE_LOAD` check says so.
- The retention of the source is longer than the longest pause plus the repair time.
- Only handu-flow writes the target. It does not correct a row that someone else changed there
  until that row changes in the source.
- The job fails when the load fails, so that a pause is noticed
  ([scheduling](scheduling-and-ci.md)).
- The comparison above runs now and then, and returns 0 and 0.

Next: [the contract of every load type](../load-types.md), [data quality
checks](data-quality-checks.md), [all error codes](../ERROR_CODES.md).
