---
title: Operate Delta Lake loads on PySpark in production
description: Run PySpark loads into Delta Lake day by day; logs, alerts from a JSON report, stuck runs, OPTIMIZE, VACUUM retention, restore, upgrades and backups.
---

# Operations handbook for Delta Lake loads

This page is for the person who looks after PySpark loads into Delta Lake tables: where to look
when a load failed, how to get alerts and row counts, what to do with a stuck run, when files are
cleaned up, and how to go back after bad data. The loads are run by [handu-flow](../index.md), an
open-source Python library that loads Delta tables from YAML files.

All scripts ran on local Spark with PySpark 4.3.0 and Delta Lake 4.5.0, on one machine that was
busy with other work. The output is copied from those runs (long lines are wrapped here), so do
not read the seconds in it as a benchmark. Databricks, Unity Catalog, Spark Connect and cloud
object stores are not verified.

The page needs handu-flow 1.1.0 or newer: leases, the load report, restore points and
`max_parallel_feeds` are not in 1.0.1 ([changelog](../CHANGELOG.md)).

The examples use the project and the scripts `spark_session.py` and `run_load.py` of [Schedule
Delta Lake loads](scheduling-and-ci.md): a folder `sales_project` with two feeds. The feed
`orders` loads `raw.orders` into `curated.orders`, the feed `customers` loads `raw.customers` into
`curated.customers_history`.

## Where to look first

| Question | Look at |
|---|---|
| Did the job work? | the exit code of the job |
| Which feed failed, and why? | `load_report.html` of the run |
| The same for a program | `load_report.json` of the run |
| Every step, warnings, stack traces | the log file of the run |
| How far is a table loaded? Who holds it? | the properties and the history of the target table |

Log and report of one run carry the same run id:

```text
sales_project/logs/2026/12/26/sales_<run id>.log
sales_project/outbound/2026-12-26/<run id>/load_report.html
sales_project/outbound/2026-12-26/<run id>/load_report.json
```

A run that was killed has a log but no report. A `config.ini` that cannot be read leaves neither.

## Read the log

The log has one line per step, also when all is well. Two searches answer most questions. What
went wrong:

```bash
grep -hE "WARNING|ERROR" sales_project/logs/2026/12/26/*.log
```

```text
2026-12-26 09:06:35,115 - SalesHub - ERROR - [Wave 0] Feed failed: customers: DataFlowError('The
  source has no Delta Change Data Feed (delta.enableChangeDataFeed is not true). ...
2026-12-26 09:08:09,916 - SalesHub - ERROR - Loading failed, terminating workflow:
  [HF-DISPATCH-002] One or more feeds of a load wave failed; later waves were not started.
  (wave=0, feeds=['customers'])
```

What was loaded:

```bash
grep -h " load of " sales_project/logs/2026/12/26/*.log
```

```text
2026-12-26 09:08:09,211 - SalesHub - INFO - Feed orders: incremental load of `raw`.`orders`
  (versions 2..4) into `curated`.`orders`: 5 read, 1 inserted, 1 updated, 0 deleted.
```

These are the lines of one run. `HF-DISPATCH-002` only says that some feed failed. The code to
look up is the one of the feed, which the report shows.

`log_retention_days` in `config.ini` decides how long day folders stay (10 days unless you set
it). With `type = rotating` all runs share one file; `standard` is easier to work with, because
overlapping runs do not mix. See [`[LOGGING]`](../CONFIGURATION.md#logging).

## Alerts and row counts from load_report.json

This script needs no Spark. It finds the newest report, prints the rows of each feed and one
`ALERT` line per failed load or check, and ends with exit code 1 when the run did not succeed. When
the run stopped earlier, for example in the validation, only the first line says so:

```python
# check_report.py
"""Print what the newest run of a project did, from its load_report.json."""

import json
import sys
from datetime import datetime
from pathlib import Path

outbound = Path(sys.argv[1]) / "outbound"
newest_day = max(day for day in outbound.iterdir() if day.is_dir())
reports = [
    json.loads(path.read_text(encoding="utf-8"))
    for path in newest_day.glob("*/load_report.json")
]
report = max(reports, key=lambda r: datetime.fromisoformat(r["run"]["started_at"]))

run, totals = report["run"], report["totals"]
print(f"{run['system_name']} {run['environment']}: {run['status']} at {run['stage']}")
print(f"rows written {totals['rows_written']}, rows deleted {totals['rows_deleted']}")
for feed in report["feeds"]:
    load = feed["load"] or {}
    print(
        f"  {feed['id']}: {feed['status_text']},"
        f" inserted={load.get('rows_inserted')} updated={load.get('rows_updated')}"
        f" deleted={load.get('rows_deleted')} seconds={load.get('duration_seconds')}"
    )

failed = [feed for feed in report["feeds"] if feed["status"] == "failed"]
for feed in failed:
    load = feed["load"] or {}
    if load.get("error_code"):
        print(f"ALERT {feed['id']}: {load['error_code']}")
    for check in feed["checks"]:
        if check["status"] in ("failed", "error"):
            print(f"ALERT {feed['id']}: {check['name']} on {check['column']}: {check['status']}")
sys.exit(1 if failed or run["status"] != "succeeded" else 0)
```

```bash
python check_report.py sales_project
```

After a run in which one source had lost its Change Data Feed:

```text
SalesHub dev: failed at LOAD
rows written 2, rows deleted 0
  customers: Load failed, inserted=0 updated=0 deleted=0 seconds=0.393
  orders: Loaded, inserted=1 updated=1 deleted=0 seconds=95.191
ALERT customers: HF-LOAD-011
```

After a run that a data quality check stopped:

```text
SalesHub dev: stopped at PRE_LOAD_CHECKS
rows written 0, rows deleted 0
  customers: Not loaded, inserted=None updated=None deleted=None seconds=None
  orders: Check failed, not loaded, inserted=None updated=None deleted=None seconds=None
ALERT orders: range_check on amount: failed
```

Before you build on it:

- The numbers of a feed are `None` when it did not load, and 0 when its load failed.
- `failed` can still mean that the data is in the target. Then `status_text` starts with `Loaded`,
  and `feed["load"]["data_written"]` is `true`. [Load report](../RUN_REPORT.md) lists the cases.
- **No new report is a problem too.** This script happily reads yesterday's. Alert on the exit
  code of the load first, and use the report for the details.
- Error messages can quote values from your data. Think about who reads the alert channel.

### Trends over many runs

Spark can read all reports at once. This finds feeds that get slower, or that suddenly load
nothing:

```python
# feed_history.py
"""Rows and seconds per feed over all runs of a project, from the JSON reports."""

import sys

from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[2]").getOrCreate()
reports = spark.read.option("multiLine", True).json(f"{sys.argv[1]}/outbound/*/*/load_report.json")
reports.createOrReplaceTempView("reports")
spark.sql("""
    WITH feeds AS (
      SELECT run.started_at, run.id AS run_id, explode(feeds) AS feed FROM reports
    )
    SELECT substr(started_at, 1, 19) AS started, feed.id AS feed, feed.status,
           feed.load.rows_inserted AS inserted, feed.load.rows_updated AS updated,
           feed.load.duration_seconds AS seconds, feed.load.error_code
    FROM feeds
    ORDER BY started, feed
""").show(100, truncate=False)
```

```bash
python feed_history.py sales_project
```

Some lines of the result:

```text
+-------------------+---------+---------+--------+-------+-------+-----------+
|started            |feed     |status   |inserted|updated|seconds|error_code |
+-------------------+---------+---------+--------+-------+-------+-----------+
|2026-12-26T09:05:45|customers|failed   |0       |0      |0.393  |HF-LOAD-011|
|2026-12-26T09:05:45|orders   |loaded   |1       |1      |95.191 |NULL       |
|2026-12-26T09:08:55|customers|failed   |0       |0      |1.685  |HF-LOAD-012|
|2026-12-26T09:08:55|orders   |unchanged|0       |0      |0.619  |NULL       |
|2026-12-26T09:10:41|customers|loaded   |1       |0      |72.174 |NULL       |
|2026-12-26T09:10:41|orders   |unchanged|0       |0      |0.933  |NULL       |
|2026-12-26T09:28:08|customers|unchanged|0       |0      |0.492  |NULL       |
|2026-12-26T09:28:08|orders   |loaded   |2       |0      |62.469 |NULL       |
+-------------------+---------+---------+--------+-------+-------+-----------+
```

## What handu-flow keeps on your tables

There is no control database. The progress of a feed is stored in the properties of its target
table, and leases in the history of the target. This script shows both, and the size of the
staging schema:

```python
# table_facts.py
from spark_session import build_spark

spark = build_spark()

# 1. The progress that handu-flow keeps on the target.
spark.sql("SHOW TBLPROPERTIES curated.orders").show(truncate=False)

# 2. Is the target behind its source?
loaded = spark.sql(
    "SHOW TBLPROPERTIES curated.orders ('handuflow.sourceVersion')"
).first()["value"]
waiting = spark.sql("DESCRIBE HISTORY raw.orders").where(f"version > {loaded}").count()
print(f"loaded up to source version {loaded}, newer source commits: {waiting}")

# 3. Size of the staging schema.
for table in spark.sql("SHOW TABLES IN staging").collect():
    detail = spark.sql(f"DESCRIBE DETAIL staging.`{table.tableName}`").first()
    print(f"{table.tableName}: {detail.numFiles} files, {detail.sizeInBytes} bytes")

# 4. The newest commits of the target.
history = spark.sql("DESCRIBE HISTORY curated.orders")
history.select("version", "operation", "userMetadata").show(12, truncate=50)
```

```text
+----------------------------------+------------------------------------+
|key                               |value                               |
+----------------------------------+------------------------------------+
|delta.deletedFileRetentionDuration|interval 168 hours                  |
|delta.minReaderVersion            |1                                   |
|delta.minWriterVersion            |2                                   |
|handuflow.loadType                |INCREMENTAL_CDC                     |
|handuflow.sourceTableId           |d33fa5c9-2236-4ecf-b24b-d4f9e848c114|
|handuflow.sourceVersion           |17                                  |
|handuflow.staleColumns            |[]                                  |
+----------------------------------+------------------------------------+

loaded up to source version 17, newer source commits: 0
t_stg__curated_15064433330156e2__orders__s: 1 files, 3570 bytes
t_stg__curated_e145dc8684e897a7__customers_history__s: 1 files, 3317 bytes
t_system_restore: 1 files, 15665 bytes
t_system_restore_history: 1 files, 14737 bytes
+-------+-----------------+--------------------------------------------------+
|version|        operation|                                      userMetadata|
+-------+-----------------+--------------------------------------------------+
|    127|           UPDATE|handuflow:lease:{"application_id": "local-17982...|
|    126|       VACUUM END|                                              NULL|
|    125|     VACUUM START|                                              NULL|
|    124|         OPTIMIZE|                                              NULL|
|    123|SET TBLPROPERTIES|                                              NULL|
|    122|            MERGE|handuflow:30b1becc-5315-4d4e-b044-cebbf7a7af60:...|
|    121|           UPDATE|handuflow:lease:{"acquired_at": "2026-12-26T04:...|
|    120|           UPDATE|handuflow:lease:{"application_id": "local-17982...|
|    119|           UPDATE|handuflow:lease:{"acquired_at": "2026-12-26T04:...|
|    118|           UPDATE|handuflow:lease:{"application_id": "local-17982...|
|    117|       VACUUM END|                                              NULL|
|    116|     VACUUM START|                                              NULL|
+-------+-----------------+--------------------------------------------------+
only showing top 12 rows
```

| Property | Read it as |
|---|---|
| `handuflow.sourceVersion` | the source version the target holds; the next run starts after it |
| `handuflow.loadType` | the load type that owns this table |
| `handuflow.sourceTableId` | shows whether the source was dropped and created again |
| `delta.deletedFileRetentionDuration` | set from `vacuum_hours` of the feed |

[Table properties](../load-types.md#table-properties) has the full list.

- **Never change `handuflow.*` by hand.** The one exception is `handuflow.nextLoadMode`, which is
  made for you ([below](#frequent-errors-and-what-to-do)).
- "Newer source commits" can be more than 0 without new rows: maintenance is a commit too.
- Commits such as `UPDATE` with `handuflow:lease:` in `userMetadata` change no row. Each run makes
  at least two of them per target, so the history is longer than the number of loads.

## Leases and stuck runs

A run takes a lease on each of its targets, so that two runs do not write one table at the same
time. A run that ends, also with an error, gives them back. A run that was killed cannot. The next
run then stops with stage `LOAD_LEASE` and `HF-LOAD-023`.

**Waiting is always right.** A lease of a dead run expires by itself: after `duration_seconds`
plus `skew_allowance_seconds`, 20 minutes by default. The next run after that takes it over.

If you cannot wait, look who holds it, and break it only when you are sure that the process is
gone:

```python
# lease.py
"""Show who holds the lease of each target, and break it after a confirmation."""

import sys

from handuflow import break_target_lease, lease_status

from spark_session import build_spark

spark = build_spark()
held = []
for target in sys.argv[1:]:
    status = lease_status(spark, target)
    print(f"{target}: held={status['held']}")
    if status["held"]:
        held.append(target)
        for name in ("run_id", "host", "pid", "age_seconds", "expires_in_seconds"):
            print(f"  {name}: {status[name]}")

if held and input("Is that process really gone? Type yes: ") == "yes":
    for target in held:
        epoch = break_target_lease(spark, target, reason="driver was killed")
        print(f"{target}: lease broken, epoch is now {epoch}")
```

A run was ended with `kill -9` while it loaded. Afterwards:

```bash
python lease.py curated.orders curated.customers_history
```

```text
curated.orders: held=True
  run_id: 1d9b9dab-7b20-4a0e-a571-72769306c395
  host: etl-host
  pid: 393708
  age_seconds: 52.4
  expires_in_seconds: 847.6
curated.customers_history: held=True
  run_id: 1d9b9dab-7b20-4a0e-a571-72769306c395
  host: etl-host
  pid: 393708
  age_seconds: 60.6
  expires_in_seconds: 839.4
Is that process really gone? Type yes: curated.orders: lease broken, epoch is now 17
curated.customers_history: lease broken, epoch is now 17
```

(The host name is replaced by `etl-host`.) The next run loaded normally and picked up the rows of
the killed one.

- **Name every target of the project.** The error message names only one table, but the dead run
  held all of them. After breaking just that one, the next run stops at the next table.
- Look on the host for the process id first. Breaking the lease of a run that still works does not
  damage the table, but that run then fails with `HF-LOAD-024`.
- Leases hold back handu-flow only, not other programs that write the table.

All settings: [`[LOAD_LEASE]`](../CONFIGURATION.md#load_lease). The exact guarantees: [Overlapping
runs](../load-types.md#overlapping-runs).

## Tuning

Measure first: sort the output of `feed_history.py` by `seconds`, or open the **Timeline** of the
HTML report. Change one thing at a time.

**Feeds at the same time.** Feeds that do not depend on each other load in parallel, at most 32 at
once. Lower it when the driver runs out of memory or the feeds take the cores from each other:

```ini
[ORCHESTRATION]
max_parallel_feeds = 4
```

**Shuffle partitions.** Spark uses 200 unless you set something else. That is a lot for small
tables on a few cores. handu-flow uses the session you give it, so set it where the job starts,
for example `--conf spark.sql.shuffle.partitions=4` as in the test runs of this page. Choose a
number that fits your cores and your largest feed.

**Fewer small files.** Each load adds files to the target. `OPTIMIZE` joins small ones, and
`ZORDER BY` puts rows with close values into the same files, which helps queries that filter on
that column. In the feed file:

```yaml
feed_specs:
  primary_key: "order_id"
  optimize_command:
    enabled: true
    zorder_by: ["customer_id"]
```

- It runs after each load that wrote something, so its cost comes with every load. For large
  tables limit it to one partition with `where`, or leave it off.
- Delta accepts only partition columns in `where`, and no partition column in `zorder_by`.
- If `OPTIMIZE` fails (`HF-LOAD-007`), the run fails but the data is already loaded.

**Two Spark settings to leave off.** With `spark.sql.files.ignoreMissingFiles` or
`spark.sql.files.ignoreCorruptFiles` on, the loads have to wait for each other
([why](../load-types.md#preconditions)).

## Retention and VACUUM

Delta keeps the files of old table versions until `VACUUM` removes them. handu-flow runs `VACUUM`
on a target after each load that wrote something. A run that finds nothing new does not.

| Setting | Where | Decides |
|---|---|---|
| `vacuum_hours`, at least 168 | feed file | how far back the **target** can be read and restored |
| `delta.deletedFileRetentionDuration` | **source** table, 7 days unless set | how long a feed may pause |
| `delta.logRetentionDuration` | either table, 30 days unless set | how long the history is kept |

- Do not set `delta.deletedFileRetentionDuration` on a target by hand. The next load sets it from
  `vacuum_hours`.
- For restores up to 30 days back, use `vacuum_hours: 720`. The price is storage: every old file
  stays that long.
- handu-flow never vacuums a source that it does not write itself. Whoever does must leave the
  changes that the feeds have not read yet. Before a long pause, raise the retention of the
  source: [Source versions older than the
  retention](../load-types.md#source-versions-older-than-the-retention).
- Your own `VACUUM ... RETAIN n HOURS` on a target does not remove more: Delta 4.5 uses
  `delta.deletedFileRetentionDuration` instead of `n`. Do not lower that property, and never use
  `RETAIN 0 HOURS`: restore points stop working when their files are gone.

## Storage used by reports, logs and staging

| What | Where | Cleaned up |
|---|---|---|
| logs | `<project>/logs/` | by handu-flow, after `log_retention_days` (type `standard`) |
| load reports | `<project>/outbound/` | **never**: you do it |
| staging tables | the staging schema | the next load of the feed that writes replaces its table |
| `t_system_restore`, `t_system_restore_history` | the staging schema | never; rows are only added |
| old files of the targets | the target tables | by `VACUUM`, see above |

A report of two feeds took about 110 KB. Remove day folders older than 90 days, for example once a
week from cron:

```bash
find sales_project/outbound -mindepth 1 -maxdepth 1 -type d -mtime +90 -exec rm -r {} +
```

Try it with `-print` in place of the `-exec` part first. If your alerts or trends read the JSON
files, copy them away before.

There is one staging table per target. It keeps the rows of the last load until the next one, so
after the first load, and after each `FULL_LOAD`, it is about as big as the source. Two things
follow: give the staging schema the same access rules as the data itself, and when you remove a
feed from the project, drop its staging table by hand. Do not drop the two `t_system_restore`
tables: they hold the restore points and the hold of a restore.

## Frequent errors and what to do

Start with the code in the report. "Run again" is safe in every row: a load does not add rows
twice ([Re-runs](../load-types.md#re-runs)).

| Stage or code | What happened | What to do |
|---|---|---|
| `HF-CONFIGURATION-*` | `config.ini` cannot be used | Correct it. Nothing was loaded. |
| `HF-VALIDATION-*` | a feed file is wrong | Correct the named file. [Check it in the pull request](scheduling-and-ci.md#validate-in-a-pull-request) next time. |
| `PRE_LOAD_CHECKS` | bad data in a source; nothing was loaded | Correct the source, run again. |
| `POST_LOAD_CHECKS` | bad data in a target; it is loaded already | Look at the target. Correct the source and run again, or [restore](#runbook-go-back-after-a-bad-load). |
| `HF-DATA-QUALITY-010`, `HF-LOAD-001` | the source table does not exist | Check the name and the rights. |
| `HF-LOAD-011` | the source has no Change Data Feed | Turn it on. If it was on before, expect `HF-LOAD-012` next. |
| `HF-LOAD-012` | the changes cannot be read any more | **Do not drop the target.** If the reason names a retention, [raise it](../load-types.md#source-versions-older-than-the-retention). Otherwise [compare snapshots](#the-changes-of-a-source-are-gone). |
| `HF-LOAD-015` | a source column starts with `__x_` | The source is the target of another feed: [name the columns to take](../load-types.md#feeds-that-read-another-feeds-target). |
| `HF-LOAD-017`, `-018` | a key is NULL or double | Correct the source, then follow [After a bad key](../load-types.md#after-a-bad-key). |
| `HF-LOAD-019` | a source column changed its type or name | [Schema changes](../load-types.md#schema-changes-in-the-source). |
| `HF-LOAD-007`, `-008`, `-027` | the maintenance after the load failed | The data is loaded. Correct the option. The next run succeeds even if you do not, when the source has nothing new: the maintenance is only tried again with the next load that writes. |
| `HF-LOAD-021`, `-022`, `-024`, `-026` | reading was interrupted, or something else moved | Run again. |
| `HF-LOAD-023` | another run holds the target | Wait, or see [stuck runs](#leases-and-stuck-runs). |
| `HF-LOAD-010` | the source was recreated, or replaced by an older copy (a `RESTORE TABLE` of the source is no problem) | Read [the losses](../load-types.md#recovering-from-change_feed_unavailable) before you drop a target. |
| `HF-RESTORE-001` | runs are on hold after a restore | Finish the [runbook](#runbook-go-back-after-a-bad-load). |

All codes: [Error codes](../ERROR_CODES.md).

### The changes of a source are gone

Someone switched the Change Data Feed of `raw.customers` off, a row was added, and it was switched
on again. The changes in between were never recorded, and the load stops with `HF-LOAD-012`. Tell
the next load to compare the two source versions instead:

```sql
ALTER TABLE curated.customers_history
SET TBLPROPERTIES ('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')
```

The next run loaded the missing row, and handu-flow removed the property. It is needed once per
incident, not as a permanent setting. It works as long as `VACUUM` has not removed the older
version of the source.

## Runbook: go back after a bad load

Every run that loaded all feeds records a restore point. A restore puts **all** targets of the
project back together. In this example two orders with a wrong amount of 99999.00 were loaded.

**1. Stop the schedule**, so that no run starts while you work.

**2. Choose the restore point and restore.** Take the last one before the bad run. Do not copy
`points[1]` without looking at the times:

```python
# restore_1.py
from handuflow import Orchestrator

from spark_session import build_spark

spark = build_spark()
hf = Orchestrator(spark, "sales_project")

points = hf.list_restore_points()  # newest first
for point in points[:3]:
    print(point.restore_point_id, point.created_at, "failed checks:", point.failed_checks)

wanted = points[1].restore_point_id  # the run before the bad one
check = hf.validate_restore_point(wanted)
print("restorable:", check.restorable, check.problems, check.warnings)

if check.restorable:
    result = hf.restore(wanted, initiated_by="data on call")
    print(result.status, "- runs on hold:", result.runs_held)
    for table in result.tables:
        print(" ", table.target, table.status)
```

```text
HFRP-159c4b0f-59b9-4e85-a71b-7148a35fc0a6 2026-12-26 04:28:32.539129+00:00 failed checks: 0
HFRP-613f6743-a4ac-4d01-ae6a-e2905d4f81c8 2026-12-26 04:26:43.936561+00:00 failed checks: 0
HFRP-c21a8eac-eaad-4b56-8428-f9accba822fd 2026-12-26 04:26:11.071459+00:00 failed checks: 0
restorable: True () ()
COMPLETED - runs on hold: True
  `spark_catalog`.`curated`.`customers_history` UNCHANGED
  `spark_catalog`.`curated`.`orders` RESTORED
```

**3. Look at the tables.** Runs load nothing now. A run that starts anyway ends like this:

```text
STOPPED at RESTORE_HOLD: the tables were restored (restore point
  HFRP-613f6743-a4ac-4d01-ae6a-e2905d4f81c8, execution
  HFRX-960a8f99-d471-4043-8f14-84984730ac0d). Check them, and correct the source if it was the
  cause, then call release_restore_hold(); nothing was loaded.
error code: HF-RESTORE-001, report:
  sales_project/outbound/2026-12-26/d77a3ab3-9f33-4a34-8021-c0f31a41edfa/load_report.html
```

Was it the wrong restore point? `hf.undo_restore()` goes back, as long as the hold is not
released.

**4. Correct the source, then release the hold and run.** The order matters. The next run loads
everything again that the source gained since the restore point. When the bad rows are still in
the source, they come back; that is what happened in our first try.

```python
# restore_2.py
from handuflow import Orchestrator

from spark_session import build_spark

spark = build_spark()
spark.sql("DELETE FROM raw.orders WHERE amount = 99999.00")  # correct the source first

hf = Orchestrator(spark, "sales_project")
print("released:", hf.release_restore_hold(released_by="data on call"))
result = hf.run()
print(result.success, result.stage)
spark.sql("SELECT max(amount) AS highest FROM curated.orders").show()
```

```text
released: True
True COMPLETED
+-------+
|highest|
+-------+
|  80.00|
+-------+
```

**5. Start the schedule again**, and write down what happened. `hf.restore_history()` lists who
restored and released what, and when.

What can stop you:

- With `vacuum_hours: 168` you can go back about 7 days.
- Only targets go back. Sources, and tables of other programs that read the targets, do not.
- Readers can see some tables restored and others not yet while it works.
- An `APPEND_LOAD` that reads a restored table needs extra care.

All rules: [System restore points](../restore.md).

## Upgrade handu-flow

1. Read the [changelog](../CHANGELOG.md) from your version to the new one. Look for "Before
   upgrading" and for changed rules.
2. Install the new version in a test environment and run `validate_project.py` on the project. New
   versions can refuse a file that an old one accepted.
3. Run the project there against a copy of the source tables.
4. Stop the schedule and wait until no run is active.
5. Upgrade **every** machine that loads this project at the same time. Leases protect only against
   runs of a version that knows them.
6. Run once by hand, read the report, then start the schedule again.

Write the exact version into your `requirements.txt`, so that an upgrade is a decision. Each
GitHub release from 1.1.0 on names the Spark, Delta Lake, Java and Python versions it was tested with.

Going back to an older version is not tested here. Versions without the load report refuse the
`outbound` folder in the project: move it away first.

## What to back up

A restore point is not a backup. It needs the old files of the same table, and it does not help
when the table or the storage is lost.

| What | Why | How |
|---|---|---|
| the project folder without logs and reports | it describes every load | Git |
| `APPEND_LOAD` and `SCD_TYPE_2` targets | they hold rows and history the source no longer has | copy the whole table folder |
| `INCREMENTAL_CDC` and `FULL_LOAD` targets | can be loaded again from the source | only if that takes too long |
| staging tables | written again by each load | no |

Copy the **whole table folder including `_delta_log`**, and only while no run is active. A copy
made with `CREATE TABLE ... AS SELECT` has the rows, but not the properties with the progress, and
a feed that reads changes refuses to go on with it (`HF-LOAD-014`).

This was tested on a local disk with `curated.customers_history`: copy the folder, drop the table,
copy the folder back to the same place, and register it again with `CREATE TABLE
curated.customers_history USING delta LOCATION '<folder>'`. The next run loaded only the one new
row, and the history was complete. Test the same on your own storage before you need it.

## A short routine

| When | Do |
|---|---|
| after every run | exit code, and `ALERT` lines when it is not 0 |
| every week | look at the trend of seconds and rows; remove old report folders |
| every month | `validate_restore_point()` on a point you would want to use |
| before a long pause | raise the retention of the change-feed sources |
| before an upgrade | the six steps above |

More: [User guide](../USER_GUIDE.md), [Load types](../load-types.md), [FAQ](../FAQ.md),
[Glossary](../GLOSSARY.md).
