---
title: Delta Lake load questions and errors, FAQ
description: Short answers on loading Delta Lake tables with PySpark and handu-flow, such as reloads, new columns, refused loads, conflicts, retention and Databricks.
---

# Questions and troubleshooting

This page answers common questions about loading Delta Lake tables with PySpark: how to reload a
table, add a column, or read an error message. The answers are for
[handu-flow](index.md), an open-source Python library that runs such loads from YAML files.

The commands were run on local Spark (PySpark 4.3.0, delta-spark 4.5.0). In them, a feed named
`customers` loads `raw.customers` into `curated.customers`. Leases, the load report and restore
need handu-flow 1.1.0 or newer ([changelog](CHANGELOG.md)). Words you do not know are
in the [glossary](GLOSSARY.md).

- [Before you start](#before-you-start): platforms, versions, licence
- [Everyday tasks](#everyday-tasks): reload, add a column, run a part, go back
- [Errors](#errors): why a load was refused, and what to do

## Before you start

### What does handu-flow stand for?

handuFLOW is the Framework for Lakehouse Orchestration and Workflows. It is developed by Harsh
Handoo ([about](about.md)).

### Does it work on Databricks, or with Unity Catalog?

Not verified. handu-flow is tested on local Spark only. Databricks Runtime, Unity Catalog, Spark
Connect and cloud object stores (S3, ADLS, GCS) were not tested. If you try it there, install it
without the extra (`pip install handu-flow`), so that the platform's own Spark stays, and use
tables you can afford to lose. S3 with several drivers also needs a log store that Delta supports
for that ([details](load-types.md#what-is-not-guaranteed)).

What each platform would need is on the page about
[cloud platforms](guides/cloud-platforms.md).

### Does it need a server or a scheduler?

No server. It is a library: `Orchestrator(spark, folder).run()` works inside your Spark driver and
returns. It has no scheduler either, so call it from cron, Airflow or another job tool
([scheduling](guides/scheduling-and-ci.md)).

### Does it support streaming?

No. Each run is a batch: it loads what the source gained since the last run, and ends. For fresher
data, run it more often.

### Which versions of Python, Spark, Delta Lake and Java do I need?

Python 3.12 or newer, PySpark 4.1 or newer (below 5), delta-spark 4.5 or newer (below 5), and Java
17 or 21. Spark 3 is not supported. The tested versions are in the
[compatibility table](https://github.com/hhandoo/handu-flow/blob/main/README.md#compatibility).

### Does it run on Windows?

Native Windows is not tested. Use WSL2, where it is a normal Linux installation
([installation](INSTALLATION.md#windows)). The separate
[configurator](https://github.com/hhandoo/handu-flow/blob/main/configurator/README.md), a desktop
app that edits the YAML files, does run on Windows, and also on macOS and Linux.

### What does it cost, and what is the licence?

Nothing. It is open source under the
[MIT licence](https://github.com/hhandoo/handu-flow/blob/main/LICENSE). PySpark and Delta Lake are
separate packages under Apache-2.0.

### Does it send telemetry?

No. handu-flow sends nothing about you, your data or your runs. Logs and reports are files in your
project folder. They can name tables and quote single values, so decide who may read them.

### Can it load from CSV, Parquet, JDBC or an API?

It reads what your Spark session can read as a **table or view**. A source that is not a Delta table
works with `FULL_LOAD` only, and is loaded again in every run, because it has no version. For CSV
files, make a table over the folder first and name `raw.cities` as the source:

```sql
CREATE TABLE raw.cities (city STRING, country STRING)
USING csv OPTIONS (path 'landing/cities', header 'true')
```

Spark looks for a relative path like this one below the folder of the `raw` database, so use a full
path or URI in practice. Each run looks for new files once, before its checks. That covers the source,
and the tables your own SQL reads ([custom selection](guides/feed-recipes.md#custom-sql),
`custom_check`, `dependency_datasets`), also when you cached them.

It does not call APIs. The other load types need a Delta source with the Change Data Feed. Targets
are always Delta tables.

### Can I stop using it later?

Yes. The targets are ordinary Delta tables that any Delta reader can use. What stays is the `__x_`
columns, some table properties whose names start with `handuflow.`, and the staging tables, which
you can drop.

## Everyday tasks

### How do I run only one feed?

There is no option for it. `run()` always takes every feed file of the project, and
`feed_meta.pipeline` is only a label. In practice:

- A feed whose Delta source did not change writes no data, so running all feeds is often fine.
- For feeds with a schedule of their own, make a second project folder. Give it another
  `system_name`, so that [restore points](restore.md#what-is-guaranteed-and-what-is-not) stay apart.
  `depends_on` works only inside one project.

### How do I backfill or reload a target from the start?

Drop the target. The next run loads the whole source again:

```sql
DROP TABLE curated.customers
```

What you lose depends on the load type:

| Load type | Lost when you drop the target |
|---|---|
| `FULL_LOAD` | nothing: the target is a copy of the source |
| `INCREMENTAL_CDC` | only the values of columns that the source has dropped |
| `APPEND_LOAD` | rows the source no longer has |
| `SCD_TYPE_2` | **all history** |

Old rows that you add to the source later need no reload: they are changes like any other, and
the next run loads them. After a drop, restore points from before it cannot be restored any more.

If a feed of another type than `FULL_LOAD` reads the table you dropped, it stops with `HF-LOAD-010`:
for it, the source was recreated. Its target must then be dropped too, with the losses above.

### How do I make a load compare the whole table once?

Set this property on the target. The next run compares the source with the target instead of reading
the change feed, and then removes the property:

```sql
ALTER TABLE curated.customers
SET TBLPROPERTIES ('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')
```

An `APPEND_LOAD` compares two versions of the source instead, and waits until the source has
changed. A `FULL_LOAD` ignores the property. The comparison keeps the history of an `SCD_TYPE_2`
target. It is the repair for several errors below
([rules](load-types.md#recovering-from-change_feed_unavailable)).

### How do I add a column?

Add it to the source. The next load that has something to load adds it to the target; rows loaded
before have `NULL` there.

```sql
ALTER TABLE raw.customers ADD COLUMN email STRING
```

With `enforce_schema`, the target gets only the listed columns, so add the field there too. Do both
together: a column that was in the source **before** you list it stops `INCREMENTAL_CDC` and
`SCD_TYPE_2` with `HF-LOAD-019`, because its old values are not in the change feed. Then
[compare once](#how-do-i-make-a-load-compare-the-whole-table-once).

### What happens when a source column is renamed or removed?

- **Removed:** the column stays in the target, with `NULL` in rows loaded afterwards. A `FULL_LOAD`
  drops it. If `enforce_schema` lists the column, every load type stops with `HF-LOAD-005` until you
  take it out of the list.
- **Renamed:** `INCREMENTAL_CDC` and `SCD_TYPE_2` stop with `HF-LOAD-019`.
  [Compare once](#how-do-i-make-a-load-compare-the-whole-table-once); the target then has both
  columns. `APPEND_LOAD` goes on, with new rows under the new name.
- **Another type:** all but `FULL_LOAD` stop with `HF-LOAD-019`. Two changes are fine: a longer
  `VARCHAR`, and a column that `enforce_schema` casts to the same type as before.

All cases: [schema changes](load-types.md#schema-changes-in-the-source).

### How do I change the load type of a table?

A target belongs to one load type, and another one is refused with `HF-LOAD-013`. Change the type in
the YAML file **and** the target name, run, and point readers to the new table. Or drop the old
target first, if the [losses above](#how-do-i-backfill-or-reload-a-target-from-the-start) are
acceptable.

### Can several sources go into one target?

Not with several feeds: a target has exactly one feed (`HF-VALIDATION-105`). Use one `FULL_LOAD`
with a [SQL file](guides/feed-recipes.md#custom-sql) that joins or unions the tables.

### What are the `__x_` columns, and can I hide them?

They are handu-flow's own columns: the run that loaded a row, a hash of its values, the source
version and, for `SCD_TYPE_2`, the validity
([list](load-types.md#metadata-columns)). Do not drop or change them; loads use them. Give readers
a view without them:

```sql
CREATE VIEW curated.customers_clean AS
SELECT * EXCEPT (__x_run_id, __x_row_hash, __x_load_type, __x_ingestion_date, __x_source_version)
FROM curated.customers
```

### How do I undo a bad load?

Put all targets back to the state after an earlier run with `restore()`. With the default
`vacuum_hours` you can go back about 7 days. Correct the source before you let runs start again:
[system restore](restore.md).

### Why does a small load take several seconds?

Each feed has fixed work: a staging table, a commit, `OPTIMIZE` if it is on, `VACUUM`, and the
lease. For small tables this is most of the time. The
[README](https://github.com/hhandoo/handu-flow/blob/main/README.md#performance) has measured times
from one PC. Feeds without dependencies between them load in parallel
([`max_parallel_feeds`](CONFIGURATION.md#orchestration)).

### How do I check feed files without loading?

Use `ValidationRunner`, for example in CI
([user guide](USER_GUIDE.md#6-validate-without-loading)). It finds wrong keys, names and cycles. It
does not look at the tables.

## Errors

### Where do I find the real reason of a failed run?

A failed load is raised as `HF-DISPATCH-002`, which only says that a feed failed. The reason is its
`__cause__`, and is also in the [load report](RUN_REPORT.md) and the log:

```python
from handuflow import DataFlowError, Orchestrator

try:
    result = Orchestrator(spark, "shop").run()
    print(result.success, result.stage, result.error_code)
except DataFlowError as error:
    print(error.code)
    print(error.__cause__.code, error.__cause__.message[:75])
```

For a target loaded by another load type, this prints:

```text
HF-DISPATCH-002
HF-LOAD-013 The target was loaded by a different load type (handuflow.loadType).
```

All codes are in [ERROR_CODES.md](ERROR_CODES.md).

### Why was my load refused?

handu-flow stops rather than write data it is not sure about. Nothing was written to the target of
the refused feed. The usual codes:

| Code | Reason | What to do |
|---|---|---|
| `HF-LOAD-011` | The source has no Change Data Feed | [Turn it on](#change-data-feed-is-not-enabled-or-not-available) |
| `HF-LOAD-012` | The changes cannot be read any more | [Read this first](#change-data-feed-is-not-enabled-or-not-available) |
| `HF-LOAD-013` | Another load type made the target | [Change the load type](#how-do-i-change-the-load-type-of-a-table) |
| `HF-LOAD-014` | The target exists, but not from handu-flow | Use a new target name |
| `HF-LOAD-015` | The source has `__x_` columns | [Chained feeds](guides/feed-recipes.md#chained-feeds) |
| `HF-LOAD-017`, `-018` | The key is `NULL` or occurs twice | [Bad key](#null_key-or-duplicate_key) |
| `HF-LOAD-019` | The source schema changed | [Columns](#what-happens-when-a-source-column-is-renamed-or-removed) |
| `HF-LOAD-023` | Another run holds the target | [Lease](#target_lease_held-another-run-holds-the-target) |

One warning: a `FULL_LOAD` does **not** refuse a table that something else filled. It replaces it.

### Change Data Feed is not enabled, or not available

`HF-LOAD-011` means that the source has no Change Data Feed. Turn it on; changes are recorded from
then on:

```sql
ALTER TABLE raw.customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true)
```

`HF-LOAD-012` means that it is on, but the changes since the last load cannot be read. **Do not drop
the target.** Look at the reason in the message:

- It names `delta.deletedFileRetentionDuration`: the changes are older than the source's retention
  (7 days by default), which happens when a feed paused. Raise the retention and run again:

```sql
ALTER TABLE raw.customers SET TBLPROPERTIES (
  'delta.logRetentionDuration' = 'interval 60 days',
  'delta.deletedFileRetentionDuration' = 'interval 60 days')
```

- Otherwise the changes are gone, for example removed by `VACUUM`:
  [compare once](#how-do-i-make-a-load-compare-the-whole-table-once).

### `VACUUM` or retention errors: why at least 168 hours?

`vacuum_hours` must be from 168 (7 days) to 26280; a smaller value is refused with
`HF-VALIDATION-028`. Shorter retention can remove files that a running query still needs. It also
decides how far back time travel, chained feeds and restore can go. handu-flow writes the value to
the target's `delta.deletedFileRetentionDuration`, so do not set that property yourself.

### `ConcurrentAppendException` or another Delta write conflict

Two writers changed one table at the same time. Runs of handu-flow do not do this to each other,
because each target has a [lease](load-types.md#overlapping-runs). So look for another writer: a
notebook, another job, or a run with the lease turned off. handu-flow cannot hold those back. Let
only handu-flow write its targets, then run again.

### `TARGET_LEASE_HELD`: another run holds the target

`HF-LOAD-023`: a second run started while the first was still working. Nothing was loaded. Run it
later, or let it wait with [`wait_seconds`](CONFIGURATION.md#load_lease). To see who holds a table:

```python
from handuflow import lease_status

status = lease_status(spark, "curated.customers")
print(status["held"], status["op"], status["system_name"])
```

After a run has ended normally this prints:

```text
False release Shop
```

If a run was killed, its lease expires by itself, by default after 20 minutes (900 seconds plus 300
for clock differences). An operator can end it sooner with
[`break_target_lease`](API_REFERENCE.md#lease_status-break_target_lease).

### `NULL_KEY` or `DUPLICATE_KEY`

`INCREMENTAL_CDC` and `SCD_TYPE_2` need a key that is unique and never `NULL`. Correct the source.
If the target was loaded before, that is often not enough, because the bad change stays in the
change feed. When the next run still fails, [compare
once](#how-do-i-make-a-load-compare-the-whole-table-once). To stop such rows before a load, add
[data quality checks](guides/data-quality-checks.md) on the key.

### `SOURCE_VERSION_REGRESSED`: the source was recreated

`HF-LOAD-010`: the source was dropped and created again, or replaced by an older copy of its files,
so its changes no longer continue from the last load. (`RESTORE TABLE` on the source does not cause
this: it is a new version, and the next load compares the tables.) A `FULL_LOAD` simply reloads a
recreated source. For the others, the way out is to drop the target, with the [losses
above](#how-do-i-backfill-or-reload-a-target-from-the-start); keep a copy of an `APPEND_LOAD` or
`SCD_TYPE_2` target first. To avoid it, change a source in place and do not recreate it.

### One feed failed. What about the others?

Feeds of the same [wave](GLOSSARY.md#wave) finish, and what they loaded stays. Later waves do not
start. Correct the cause and run the whole project again: that is
[safe](load-types.md#re-runs), and feeds that are up to date are not loaded twice.

### My question is not here

Look in the [user guide](USER_GUIDE.md) and the [operations guide](guides/operations.md), or open an
[issue](https://github.com/hhandoo/handu-flow/issues). Leave out table names and values you do not
want to publish.
