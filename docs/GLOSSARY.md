---
title: Delta Lake and data loading terms explained
description: Plain explanations of terms such as change data feed, MERGE, SCD Type 2, business key, staging table, wave, lease and restore point, with links.
---

# Glossary of Delta Lake loading terms

This page explains in plain words the terms you meet when you load Delta Lake tables with PySpark,
such as change data feed, `MERGE` and SCD Type 2. It covers the general terms and those of
[handu-flow](index.md) (Framework for Lakehouse Orchestration and Workflows), an open-source Python library that runs such loads from YAML files.

| Topic | Terms |
|---|---|
| Delta Lake | [Change Data Feed](#change-data-feed), [column mapping](#column-mapping), [commit](#commit), [Delta version](#delta-version), [MERGE](#merge), [OPTIMIZE](#optimize), [partition](#partition), [retention](#retention), [time travel](#time-travel), [VACUUM](#vacuum), [ZORDER](#zorder) |
| Loading data | [append-only](#append-only), [backfill](#backfill), [batch](#batch), [business key](#business-key), [composite key](#composite-key), [full load](#full-load), [idempotent](#idempotent), [incremental load](#incremental-load), [SCD Type 1](#scd-type-1), [SCD Type 2](#scd-type-2), [snapshot](#snapshot), [source and target](#source-and-target), [upsert](#upsert) |
| handu-flow | [chained feed](#chained-feed), [custom selection](#custom-selection), [data quality check](#data-quality-check), [enforce_schema](#enforce_schema), [epoch](#epoch), [feed](#feed), [handu-flow](#handu-flow), [hold](#hold), [lease](#lease), [load report](#load-report), [load type](#load-type), [managed target](#managed-target), [metadata columns](#metadata-columns), [orchestrator](#orchestrator), [pin](#pin), [project](#project), [restore point](#restore-point), [row hash](#row-hash), [run](#run), [run snapshot](#run-snapshot), [snapshot comparison](#snapshot-comparison), [stage](#stage), [staging table](#staging-table), [threshold](#threshold), [wave](#wave) |

## Delta Lake terms

### Change Data Feed

A Delta Lake feature that records which rows each commit inserted, updated or deleted. It is off
until you set `delta.enableChangeDataFeed = true` on the table, and records from then on. Often
shortened to CDF. handu-flow reads it in every load type except `FULL_LOAD`
([guide](guides/incremental-load-change-data-feed.md)).

### Column mapping

A Delta table setting (`delta.columnMapping.mode`) that separates a column's name from its name in
the data files. It is needed to rename or drop a column without rewriting the table, and for names
with spaces. Older Delta readers cannot read such a table.

### Commit

One change of a Delta table, written to its log as a whole or not at all. Readers see the table
before or after a commit, never in between. A commit covers one table, not several.

### Delta version

The number of a commit: 0, 1, 2 and so on. handu-flow remembers the source version a target was
loaded from, so that the next run knows where to go on.

### MERGE

A SQL statement that compares two tables on a key, and updates, inserts and deletes rows of one of
them in one commit. `INCREMENTAL_CDC` and `SCD_TYPE_2` use one `MERGE` per load.

### OPTIMIZE

A Delta command that joins many small data files into fewer larger ones, so that reads are faster.
It does not change any row. A feed can run it after each load with `optimize_command`.

### Partition

A part of a table with its own folder for each value of a column, such as one folder per day.
Queries that filter on this column skip the other folders. Set it with `partition_columns`.

### Retention

How long Delta keeps old data files and log entries. It limits [time travel](#time-travel), the
Change Data Feed and restores. The default is 7 days for files and 30 days for the log.

### Time travel

Reading a table as it was at an older version or time. It works while the old files and log entries
still exist.

### VACUUM

A Delta command that deletes data files which the current version no longer uses and which are older
than the retention. handu-flow runs it after a load, with `feed_meta.vacuum_hours`.

### ZORDER

An option of `OPTIMIZE` that stores rows with similar values in the chosen columns close together. A
query that filters on them can then skip more files. Set it with `zorder_by`.

## Loading terms

### Append-only

A table that only gains rows, such as events or logs. Rows are never updated or deleted. This is the
right kind of source for `APPEND_LOAD` ([guide](guides/append-only-load.md)).

### Backfill

Loading older data, or loading a target again from the start
([how](FAQ.md#how-do-i-backfill-or-reload-a-target-from-the-start)).

### Batch

A load that starts, works on the data there is, and ends. The opposite is streaming, which runs all
the time. handu-flow is batch only.

### Business key

The column or columns that say which thing a row is about, such as `customer_id`. handu-flow uses
`composite_key` when it is given, otherwise `primary_key`. It must be unique and never `NULL` for
`INCREMENTAL_CDC` and `SCD_TYPE_2`.

### Composite key

A key of several columns, such as `order_id` with `line_no`, because one alone is not unique
([recipe](guides/feed-recipes.md#incremental-load)).

### Full load

Replacing the whole target with the whole source. The load type is `FULL_LOAD`.

### Idempotent

Safe to repeat: doing it twice gives the same result as doing it once. handu-flow's loads are built
this way, so that you can run again after a crash ([re-runs](load-types.md#re-runs)).

### Incremental load

Loading only what changed since the last load. `INCREMENTAL_CDC` applies inserts, updates and
deletes. CDC stands for change data capture.

### SCD Type 1

"Slowly changing dimension", type 1: a change overwrites the old value, and no history is kept. In
handu-flow this is what `INCREMENTAL_CDC` does.

### SCD Type 2

Type 2 keeps history: a change ends the old row and adds a new one, each with the time in which it
was valid. The load type is `SCD_TYPE_2` ([guide](guides/scd-type-2-delta-lake.md)).

### Snapshot

All rows of a table at one version. A first load reads the snapshot of the source.

### Source and target

The source is the table a feed reads. The target is the table it writes. In handu-flow each target
has exactly one feed.

### Upsert

Update the row if its key exists, insert it if not. In Delta this is done with `MERGE`.

## handu-flow terms

### Chained feed

A feed whose source is the target of another feed. It names the other one in `depends_on`
([recipe](guides/feed-recipes.md#chained-feeds)).

### Custom selection

Your own SQL query in a file, used instead of reading the source table as it is. For `FULL_LOAD`
only ([recipe](guides/feed-recipes.md#custom-sql)).

### Data quality check

A rule that rows must meet, such as "no `NULL`" or "no duplicates". A `PRE_LOAD` check reads the
source and stops the run before any load. A `POST_LOAD` check reads the target after the loads
([guide](guides/data-quality-checks.md)).

### enforce_schema

A list of columns with their types in the feed file. The load takes only these columns and casts
them; a value that does not fit stops it. It has no array, map or struct types.

### Epoch

The number of a [lease](#lease) on a target. Each new holder gets a higher one, and a commit with an
older epoch is refused. This is how a stalled run is kept from writing late.

### Feed

One YAML file under `feed_configuration/`. It describes one load: one source, one target, the load
type, the key and the checks ([all keys](CONFIGURATION.md#feed-yaml)).

### handu-flow

The library this site describes. FLOW stands for Framework for Lakehouse Orchestration and
Workflows. The package to install is `handu-flow`, the import is `handuflow`
([about](about.md)).

### Hold

The state after a restore, in which runs load nothing. It gives you time to look at the tables and
correct the source. End it with `release_restore_hold()`
([restore](restore.md#after-a-restore-the-hold)).

### Lease

A reservation of a target by one run, with an end time that the run keeps extending. A second run
that wants the same target waits or stops. If the holder dies, the lease expires. Only handu-flow
respects it ([overlapping runs](load-types.md#overlapping-runs)).

### Load report

The HTML page and JSON file each run writes to the project folder, with every feed, its changed rows
and its checks ([load report](RUN_REPORT.md)).

### Load type

How a feed writes its target: `FULL_LOAD`, `APPEND_LOAD`, `INCREMENTAL_CDC` or `SCD_TYPE_2`
([choosing one](load-types.md#choosing-a-load-type)).

### Managed target

A table that handu-flow created and marked with its own table properties. All load types but
`FULL_LOAD` refuse an existing table without these marks.

### Metadata columns

The columns handu-flow adds to each target. Their names start with `__x_`, for example `__x_run_id`
and `__x_is_current` ([list](load-types.md#metadata-columns)).

### Orchestrator

The Python class that runs a project: `Orchestrator(spark, folder).run()`
([API](API_REFERENCE.md#orchestrator)).

### Pin

To choose one version of a source at the start of a run and read only that one. Later commits wait
for the next run.

### Project

One folder with a `config.ini` and a `feed_configuration/` folder. A run always takes the whole
project.

### Restore point

A record of the state of all targets after a run that loaded every feed. You can put all targets
back to it together. It holds no copy of the data, so it is not a backup ([restore](restore.md)).

### Row hash

A SHA-256 value of a row's own columns, in `__x_row_hash`. Two rows with the same hash have the same
values, so the load can leave an unchanged row alone.

### Run

One call of `Orchestrator.run()`. It has an id, which is in the log, the report and the `__x_run_id`
column.

### Run snapshot

The pinned versions of all sources of one run. The checks and the loads read the same versions, so
the rows that were checked are the rows that are loaded
([limits](load-types.md#the-run-snapshot-and-its-limits)).

### Snapshot comparison

Finding the changes by comparing tables instead of reading the Change Data Feed. You can ask for it
once with the table property `handuflow.nextLoadMode`
([how](FAQ.md#how-do-i-make-a-load-compare-the-whole-table-once)).

### Stage

A part of a run: validation, lease, hold, checks before, loads, checks after. `result.stage` says
where a run stopped. Not the same as a staging table.

### Staging table

A helper table that a load fills first. The target is then written from it in one commit. handu-flow
makes one per target, in the schema named in `[STAGING_LAYER]`, and writes it anew in each load.

### Threshold

The part of the rows that may fail a check: `0.05` allows 5 percent. Without one, a single failing
row fails the check.

### Wave

A group of feeds that can load at the same time, because none of them depends on another. handu-flow
makes the waves from `depends_on`. The next wave starts when all feeds of the one before have
loaded. If one of them fails, it does not start.
