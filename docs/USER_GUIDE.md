---
title: "User guide: Delta Lake loads from YAML, step by step"
description: "From an empty folder to a scheduled Delta Lake load with handu-flow: install, prepare sources, write feeds, validate, run, recover."
---

# User guide

From an empty folder to a scheduled load, in the order you will need it. Each step links to
the page with the full rules.

| Step | You get |
|---|---|
| [1. Install](#1-install) | handu-flow next to a working Spark |
| [2. Prepare the source tables](#2-prepare-the-source-tables) | Sources whose changes can be read |
| [3. Create the project](#3-create-the-project) | One folder with `config.ini` and feed files |
| [4. Choose a load type](#4-choose-a-load-type) | The right contract for each target |
| [5. Add checks and dependencies](#5-add-checks-and-dependencies) | Bad data stopped before it is loaded |
| [6. Validate without loading](#6-validate-without-loading) | Mistakes found in review, not at night |
| [7. Run it](#7-run-it) | Loaded targets and a report |
| [8. Read the report](#8-read-the-report) | What happened, feed by feed |
| [9. Schedule it](#9-schedule-it) | A job that fails when the load fails |
| [10. When a run stops](#10-when-a-run-stops) | What to do for each stage |
| [11. Go back after a bad load](#11-go-back-after-a-bad-load) | Put all targets back together |
| [12. Before production](#12-before-production) | A short checklist |

## 1. Install

You need Python 3.12 or newer and Java 17 or 21.

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install "handu-flow[spark]"
python -c "import handuflow; print(handuflow.__version__)"
```

On a platform that already ships PySpark and Delta Lake, use `pip install handu-flow`. How to
build a Spark session with Delta: [INSTALLATION.md](INSTALLATION.md#spark-session).

To try it without your own data, clone the repository and run `python examples/run_example.py`.
It loads three small feeds in two waves.

## 2. Prepare the source tables

`FULL_LOAD` can read any table Spark can read. The other three load types read only what
changed, so their source must be a Delta table with the Change Data Feed on:

```sql
ALTER TABLE raw.customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
```

Delta refuses to read table versions older than the source's
`delta.deletedFileRetentionDuration`, 7 days by default. If a feed may pause for longer than
that, raise it before the pause. The command is in
[Source versions older than the retention](load-types.md#source-versions-older-than-the-retention).

The namespaces (databases) of your targets and of the staging tables are created when they are
missing. Create them yourself only when the account of the run may not do so.

## 3. Create the project

A project is one folder:

```text
handuflow_dir/
├── config.ini
└── feed_configuration/
    └── customers/
        └── customers.yml
```

`config.ini` names the system, the staging area and the log folder. Each `.yml` file describes
one feed: one source, one target. The [quick start](https://github.com/hhandoo/handu-flow#quick-start)
has a complete pair to copy, and [CONFIGURATION.md](CONFIGURATION.md) lists every key.

On Windows, macOS and Linux you can use the
[configurator](https://github.com/hhandoo/handu-flow/tree/main/configurator) instead of a text
editor. It is a desktop app with a form for each setting, and checks your changes with
handu-flow's own rules before it saves them.

Keep the project in Git and review changes like code: its SQL runs with the rights of your
Spark session. Every folder and file in the project folder must have a lower snake_case name
(`sales_eu`, not `Sales-EU`). Names that start with a dot, such as `.gitignore`, are allowed in
the project folder itself. Put a `README.md` in the folder above.

## 4. Choose a load type

| You want the target to hold | Use | Needs |
|---|---|---|
| a copy of the source, rewritten when it changes | `FULL_LOAD` | a target table you can give up (see below) |
| every row that was ever added | `APPEND_LOAD` | change feed; a source that only grows |
| the current state, updated in place | `INCREMENTAL_CDC` | change feed; a unique key without NULLs |
| the current state and the history of every key | `SCD_TYPE_2` | change feed; a unique key without NULLs |

> **A `FULL_LOAD` replaces the target table, data and columns, also a table that another job
> filled.** Use a new table name. The other three load types refuse a table handu-flow did not
> create.

A source that is not a Delta table, or a view, has no version: a `FULL_LOAD` of it rewrites the
target in every run.

A target belongs to one load type. To change it later, the target has to be loaded again from
the start; for `APPEND_LOAD` and `SCD_TYPE_2` that can lose rows or history the source no
longer has. More: [Choosing a load type](load-types.md#choosing-a-load-type).

## 5. Add checks and dependencies

Every feed needs at least one check. A `PRE_LOAD` check reads the source. If it fails, nothing
is loaded. A `POST_LOAD` check reads the target after the loads; if it fails the run fails, but
the loaded data stays.

```yaml
data_quality_checks:
  - check_group_identifier: "customers_ids"
    description: "customer ids are present and unique"
    run_type: "PRE_LOAD"
    column: "customer_id"
    checks:
      - name: "null_check"
      - name: "duplicate_check"
```

When a feed reads the table another feed writes, it needs two things: `depends_on`, and an
`enforce_schema` with the columns to take. A target also holds handu-flow's own columns
(`__x_run_id` and so on), and a source with those is refused with `HF-LOAD-015`.

```yaml
feed_meta:
  unique_identifier: "customer_report"
  depends_on: ["customers"]
  vacuum_hours: 168

feed_specs:
  primary_key: "customer_id"
  enforce_schema:
    type: "struct"
    fields:
      - {name: "customer_id", type: "integer", nullable: true, metadata: {}}
      - {name: "name", type: "string", nullable: true, metadata: {}}
```

If the second feed is not a `FULL_LOAD`, the first one's target needs the Change Data Feed too.
Set `spark.databricks.delta.properties.defaults.enableChangeDataFeed` to `true` on the Spark
session before the first run, so that new tables get it. More:
[Feeds that read another feed's target](load-types.md#feeds-that-read-another-feeds-target).

All `PRE_LOAD` checks run before the first load. So do not put one on a table that another
feed of the project writes. In the first run it does not exist yet, and the run stops. In later
runs the check sees the data from before the run, not the rows that are loaded. Use a
`POST_LOAD` check of the feed that writes it.

handu-flow sorts the feeds into waves. Feeds of one wave load at the same time, and the next
wave starts when all of them have finished. At most 32 load at once; change that with
[`max_parallel_feeds`](CONFIGURATION.md#orchestration).

## 6. Validate without loading

```python
from handuflow import SystemConfigurator, ValidationRunner

configurator = SystemConfigurator("handuflow_dir", spark)
configurator.configure()
results = ValidationRunner(configurator.get_configuration_context()).run()
for result in results:
    if not result.passed:
        print(result.validation_name, result.message)
```

Run this in the CI of your project repository. It reads only the project folder. Whether
tables and columns exist, and whether a key is really unique, shows only in a run.

## 7. Run it

```python
from handuflow import Orchestrator

result = Orchestrator(spark, "handuflow_dir").run()
print(result.success, result.stage, result.reason, result.report_path)
```

The first run of a feed loads the whole source. Later runs load what changed, and a feed whose
Delta source did not change finishes without writing a row.

## 8. Read the report

Every run writes a page you can open in any browser:

```text
handuflow_dir/outbound/2026-12-25/<run id>/load_report.html
```

![A load report: the feeds as connected blocks, with their rows and checks](assets/load-report.png)

Each block is a feed, with its source, target, checks and changed rows. A failed feed is red,
and the page opens at it. Click a block for the details. [RUN_REPORT.md](RUN_REPORT.md)
explains every part.

## 9. Schedule it

Call `run()` from your scheduler (cron, Airflow, a platform job) and let the job fail when the
load does:

```python
result = Orchestrator(spark, "handuflow_dir").run()
if not result.success:
    raise SystemExit(f"{result.stage}: {result.reason}")
```

A load error is raised as an exception, so it fails the job by itself. Alert on the job, not on
the report: a `config.ini` that cannot be read stops the run before there is anywhere to write
one.

If two runs of a project can overlap, the second stops with `HF-LOAD-023`. Set `wait_seconds`
in [`[LOAD_LEASE]`](CONFIGURATION.md#load_lease) to make it wait instead.

## 10. When a run stops

Look at the top of the report, or at `result.stage`. The report and the log name the file, the key or
the check; `result.reason` is only a summary.

| Stopped at | What was loaded | What to do |
|---|---|---|
| Validate (`VALIDATION`) | nothing | Correct the file the report or the log names. |
| Reserve targets (`LOAD_LEASE`) | nothing | Another run holds a target. Wait for it, then run again. |
| Restore hold (`RESTORE_HOLD`) | nothing | The tables were restored. Check them, correct the source, then call `release_restore_hold()` ([restore.md](restore.md#after-a-restore-the-hold)). |
| Pre-load checks (`PRE_LOAD_CHECKS`) | nothing | Correct the source data, or the check. |
| Load (raises `HF-DISPATCH-002`) | the feeds shown as loaded, and those shown as "Loaded, maintenance failed" or "Loaded, lease lost" | Correct the cause and run again. Feeds that are up to date are not loaded twice. |
| Post-load checks (`POST_LOAD_CHECKS`) | every feed | Look at the target. The data is already there. |

Running again is always safe: a load that was interrupted continues from the last version it
recorded, without duplicates or gaps ([Re-runs](load-types.md#re-runs)).

Errors you may meet, and where to read on:

| Code | In short |
|---|---|
| `HF-LOAD-012` | The changes since the last load cannot be read, for example because the source's retention is too short. **Do not drop the target**; follow [this section](load-types.md#source-versions-older-than-the-retention). |
| `HF-LOAD-017`, `HF-LOAD-018` | The key has a NULL or a duplicate. Correct the source. When the target was loaded before, also follow [these steps](load-types.md#after-a-bad-key); the bad change can stay in the change feed, so running again may not be enough. **Do not drop the target.** |
| `HF-LOAD-019` | The source's schema changed in a way the target cannot follow ([rules](load-types.md#schema-changes-in-the-source)). |
| `HF-LOAD-021` | Reading failed for another reason, such as the network. Run again. |
| `HF-LOAD-023` | Another run holds the target. |
| `HF-RESTORE-001` | The tables were restored and runs are on hold until `release_restore_hold()`. |

A killed run leaves a lease on every target of the project. They expire by themselves. When you are
sure that run is dead, an operator can end them sooner, one target at a time:

```python
from handuflow import break_target_lease, lease_status

print(lease_status(spark, "curated.customers"))
break_target_lease(spark, "curated.customers", reason="host was shut down")
```

All codes: [ERROR_CODES.md](ERROR_CODES.md).

## 11. Go back after a bad load

Each run that loaded every feed records a restore point. When bad data arrived, put all targets
back together:

```python
for point in hf.list_restore_points():
    print(point.restore_point_id, point.created_at)

hf.restore("HFRP-…")        # all targets, or none
hf.undo_restore()           # if it was the wrong one
hf.release_restore_hold()   # runs load nothing before this
```

Here `hf` is the `Orchestrator` of the project. Correct the source **before** you release the
hold: the next run loads everything the sources gained since the restore point again. With the
default `vacuum_hours` you can go back about 7 days. Details: [restore.md](restore.md).

## 12. Before production

- Try it on your platform with tables you can afford to lose. handu-flow is tested on local
  Spark; Databricks, Unity Catalog and cloud object stores are not verified yet.
- Let only handu-flow write its targets. Other writers are not held back by its leases.
- Add `null_check` and `duplicate_check` to the key of each `INCREMENTAL_CDC` and `SCD_TYPE_2`
  source that no other feed writes. `duplicate_check` looks at one column: for a
  `composite_key` use `null_check` on each column and a `custom_check` with
  `GROUP BY` over all of them.
- Check that no `FULL_LOAD` target is a table that something else fills.
- Set the retention of each change-feed source above the longest pause you expect.
- Keep a backup of `APPEND_LOAD` and `SCD_TYPE_2` targets: they hold rows the source may no
  longer have.
- Decide who may read the project folder. Logs and reports name tables and can quote values
  ([SECURITY.md](https://github.com/hhandoo/handu-flow/blob/main/SECURITY.md)).
- Plan the clean-up of old report folders. handu-flow does not delete them.
