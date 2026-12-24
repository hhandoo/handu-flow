# System restore points

> **Status: design only. Not implemented.** Nothing on this page exists in the released
> code yet; the API, tables and settings below are the planned design.

The planned feature lets handu-flow roll every feed's target table back to the state it had at the end of an
earlier successful run. This page explains:

- how restore points are created;
- what they record;
- how a restore runs;
- what it guarantees;
- what it needs from your Delta Lake setup.

## Concepts

| Term | Meaning |
|---|---|
| **Restore point (HFRP)** | A record of the exact Delta version of every feed's target table at the end of a successful run. Its id is `HFRP-<uuid4>`, e.g. `HFRP-3f2b8c1e-9d4a-4c2e-8f1a-2b7c9e0d4a61`. |
| **Restore execution** | One attempt to restore a restore point. It has its own id, `HFRX-<uuid4>`, separate from the HFRP id. |
| **System lock** | One lock per system (`[DEFAULT] system_name`). Runs and restores take it, so they never overlap. |
| **Restore hold** | After a successful restore, normal runs are refused until you release the hold. |

A restore point covers the **target tables** of feeds, and only those. It does not cover:

- **Sources:** they belong to the systems that feed handu-flow. A source that is another
  feed's target is covered as that feed's target.
- **Staging tables:** they are rebuilt on every load.
- **The restore metadata tables** themselves.

## Creating restore points

Restore points are created by `Orchestrator.run()`, at the very end of a run, while the
run still holds the system lock. Creating one only reads table versions and appends
metadata rows. It never changes a feed's data. If writing the metadata fails, the error
is logged and the run result has no restore point, but the loads stay as they are.

### When a run creates one

| Scenario | Restore point |
|---|---|
| **A.** Every feed loaded (or was unchanged) and every check passed | Yes |
| **B.** Every feed loaded, and some post-load data quality checks failed | Yes, with `restore_status` `SUCCESS_WITH_WARNINGS`. The failed checks are in `data_quality_summary`. `run()` still reports the failed checks (`success=False`, stage `POST_LOAD_CHECKS`), because the data did not pass its checks, but the loads themselves succeeded, so the state is recorded. |
| **C.** Any feed failed, validation failed, or a pre-load check stopped the loads | **No.** Feeds that did load stay loaded, as before, but the run is not a successful system cycle. The log says why no restore point was created. |
| **D.** Only some feeds ran (`run(feeds=…)` or `run(pipelines=…)`) | Yes, but only if every feed that did not run is untouched since the system's current baseline (below). Its `scope` is then `SUBSET_CARRIED_FORWARD`. Otherwise no restore point is created and the log names the feeds that changed. |

Feed statuses recorded in a restore point:

- `SUCCESS`: loaded, or source unchanged, and no post-load check on its target failed.
- `SUCCESS_WITH_WARNINGS`: loaded, but a post-load check on its target failed.
- `CARRIED_FORWARD`: did not run in this subset run; its version is taken from the
  baseline.

A check belongs to a feed when the check's table is that feed's target or source,
compared by table identifier without backticks, ignoring case. A check that belongs
to no feed still counts toward `restore_status` and is listed in the restore point's
`data_quality_summary`.

`data_quality_summary` lists every check that ran, pre-load and post-load, passed or
failed. A check that passed with some failing rows below its threshold is listed with
those rows.

A failed pre-load check stops the run before loading, so it is scenario C, not B.

### The baseline

The baseline is the last state the whole system was known to be in. It is the more
recent of:

- the newest restore point;
- the newest **completed** restore, using the versions that restore produced.

A subset run may carry a feed forward only if that feed's target is still exactly in its
baseline state: the same table (Delta table id), the same schema and the same data
files.

### What is recorded

For each feed: its id and target table, the Delta table id, the Delta version at the end
of the run, the load type, the status, the source version the target holds
(`handuflow.sourceVersion`) and its data quality results.

Versions are read only after every load, optimize and vacuum of the run has finished. A
restore point therefore records the versions the tables really ended at, not the
versions at the moment someone asks for a restore.

## Metadata tables

All four tables are Delta tables in the staging schema from `config.ini`
(`[STAGING_LAYER] catalog` and `namespace_comma_separated`). They hold metadata only;
feed data never leaves its own tables. Every row carries `system_name`, so several
systems can share one staging schema.

### `t_system_restore`: one row per restore point (append-only)

| Column | Type | Meaning |
|---|---|---|
| `restore_point_id` | string | `HFRP-<uuid4>` |
| `system_name` | string | `[DEFAULT] system_name` |
| `run_id` | string | Run that created it |
| `created_at` | timestamp | Creation time (UTC) |
| `restore_status` | string | Outcome of the run: `SUCCESS`, or `SUCCESS_WITH_WARNINGS` when any post-load check failed. Rows are never updated; whether a restore point can still be restored is checked live (see Retention). |
| `scope` | string | `FULL_RUN` or `SUBSET_CARRIED_FORWARD` |
| `feed_count` | int | Feeds included |
| `feed_versions` | map<string, bigint> | feed id → Delta version of its target |
| `feed_status` | map<string, string> | feed id → status |
| `data_quality_summary` | string | JSON: per feed, checks run, passed and failed (group, check, column, failed %, threshold) |
| `executed_feeds` | array<string> | Feeds that ran in this run |
| `previous_restore_point_id` | string | The baseline's restore point, if any |
| `created_by` | string | OS user and host of the process |
| `handuflow_version` | string | Library version |
| `metadata_version` | int | Schema version of this metadata (`1`) |

### `t_system_restore_feeds`: one row per feed per restore point (append-only)

Columns: `restore_point_id`, `system_name`, `feed_id`, `target_table`,
`delta_table_id`, `delta_version`, `load_type`, `processing_status`,
`carried_forward`, `source_version`, `data_quality_summary` and `captured_at`.

The feed rows are written **before** the `t_system_restore` row. The `t_system_restore`
row is the only proof that a restore point exists, so feed rows without it are ignored.

### `t_system_restore_history`: restore audit trail (append-only event log)

Every step of every restore execution appends one row. Rows are never updated, so the
audit trail of an execution is the ordered list of its rows.

| Column | Meaning |
|---|---|
| `execution_id` | `HFRX-<uuid4>` |
| `restore_point_id` | The requested HFRP |
| `system_name` | `[DEFAULT] system_name` |
| `event_seq` | 1, 2, 3, … within the execution |
| `event_time` | When the event happened (UTC) |
| `event_type` | `STARTED`, `VALIDATED`, `NO_OP`, `FEED_RESTORED`, `FEED_SKIPPED_ALREADY_RESTORED`, `FEED_FAILED`, `ROLLBACK_STARTED`, `FEED_ROLLED_BACK`, `FEED_ROLLBACK_FAILED`, `COMPLETED`, `ROLLED_BACK`, `FAILED_VALIDATION`, `FAILED_INCONSISTENT`, `RESUMED`, `HOLD_RELEASED`, `LOCK_FORCE_RELEASED` |
| `execution_started_at` | When the execution started; the same on all its rows |
| `execution_completed_at` | Set on the event that ends the execution (`NO_OP`, `COMPLETED`, `ROLLED_BACK`, `FAILED_VALIDATION`, `FAILED_INCONSISTENT`) |
| `overall_status` | The execution's status once this event happened: `IN_PROGRESS`, `NO_OP`, `COMPLETED`, `ROLLED_BACK`, `FAILED_VALIDATION` or `FAILED_INCONSISTENT` |
| `feed_id` | Set on feed events |
| `feed_status` | On feed events: `RESTORED`, `ALREADY_AT_TARGET`, `FAILED`, `ROLLED_BACK` or `ROLLBACK_FAILED` |
| `previous_state` | JSON, on `STARTED`: each feed's table, table id and current version before anything changed |
| `target_state` | JSON, on `STARTED`: each feed's table, table id and version from the restore point |
| `verification` | JSON, on feed events: what was compared (table id, schema, data files, `handuflow.*` properties) and whether each matched |
| `failure_details` | On failures: the error code, message and cause, or every validation problem found |
| `details` | JSON: anything else about the event, such as versions before and after a feed's restore |
| `initiated_by` | Who started the restore (the `initiated_by` argument, or the OS user and host) |

`restore_history()` returns one entry per execution, built from these rows. Each entry
has the start and completion times, the overall status, each feed's last status and
all the events.

### `t_system_lock`: one row per system

Columns: `system_name`, `lock_kind`, `holder_id`, `holder`, `acquired_at`, `expires_at`
and `reason`.

`lock_kind` values:

| Value | Meaning |
|---|---|
| `FREE` | Nothing holds the lock |
| `RUN` | A run is in progress |
| `RESTORE` | A restore is in progress |
| `RESTORE_HOLD` | A restore finished; runs wait for `release_restore_hold()` |
| `RESTORE_INCONSISTENT` | A restore failed and could not be rolled back; runs wait for `resume_restore()` or `rollback_restore()` |

## Python API

The API is on `Orchestrator`, the existing entry point:

```python
from handuflow import Orchestrator

hf = Orchestrator(spark, "/path/to/handuflow_dir")

# Normal processing creates restore points automatically.
result = hf.run()                                # every configured feed
result = hf.run(pipelines=["nightly_ingest"])    # a subset, chosen by feed_meta.pipeline
result = hf.run(feeds=["customers", "orders"])   # a subset, chosen by feed id
print(result.success, result.restore_point_id)   # restore_point_id is None if none was created

# Inspect restore points. check_availability verifies every recorded version is
# still restorable; it only reads.
for rp in hf.list_restore_points(check_availability=True):
    print(rp.restore_point_id, rp.created_at, rp.scope, rp.feed_count, rp.restorable)

# Check one restore point in full without changing anything.
report = hf.validate_restore_point("HFRP-3f2b8c1e-9d4a-4c2e-8f1a-2b7c9e0d4a61")
print(report.restorable, report.problems)

# Restore.
outcome = hf.restore("HFRP-3f2b8c1e-9d4a-4c2e-8f1a-2b7c9e0d4a61", initiated_by="jane")
print(outcome.execution_id, outcome.status)      # COMPLETED or NO_OP

# Look at the restore. Processing stays on hold until you release it.
hf.release_restore_hold(released_by="jane")

# Audit.
for execution in hf.restore_history():
    print(execution.execution_id, execution.restore_point_id, execution.status)
```

Recovering from an interrupted or inconsistent restore:

```python
hf.resume_restore("HFRX-…")     # finish restoring to the requested restore point
hf.rollback_restore("HFRX-…")   # put every feed back to its pre-restore version
```

Both calls work on the execution that holds the lock: one in `RESTORE_INCONSISTENT`
state, or one in `RESTORE_HOLD` state (`rollback_restore` undoes a completed restore
before anything else has run). If the process running a restore died, the lock is still
`RESTORE`. In that case pass `force=True` to confirm the process has stopped:

```python
hf.resume_restore("HFRX-…", force=True)
```

Both calls validate again before changing anything, and both are recorded in the audit
trail.

Recovering from a run that crashed while holding the lock (`RUN` locks only):

```python
hf.force_release_lock(reason="run 7c1e… crashed on the driver")
```

A `RUN` lock also expires on its own after `[RESTORE] run_lock_timeout_minutes`
(default 720). Restore locks never expire on their own; they always need one of the
calls above.

Errors are raised as `RestoreError` (a `HanduflowError`) with codes from `RestoreErrors`
(`HF-RESTORE-NNN`). Each message says what to do next.

`run()` never raises because of the lock. When a restore, a restore hold, an
inconsistent restore or another run holds the lock, `run()` validates nothing, loads
nothing and returns `success=False` with stage `LOCKED` and a reason naming the holder.
`RunResult` gains one field, `restore_point_id`, which is `None` when the run created
no restore point. Existing fields keep their meaning.

## How a restore runs

`restore(restore_point_id)`:

1. **Check the id.** It must be `HFRP-` followed by a canonical lower-case UUID. Nothing
   is read before this passes.
2. **Take the system lock** as `RESTORE`. This fails if a run or another restore holds
   it, or if a failed restore left it `RESTORE_INCONSISTENT`. A `RESTORE_HOLD` from an
   earlier restore may be replaced.
3. **Read the restore point:** the `t_system_restore` row and all its feed rows. A
   missing row means `RESTORE_POINT_NOT_FOUND`. A number of feed rows different from
   `feed_count` means `RESTORE_POINT_CORRUPT`.
4. **Validate every feed before touching any**, and report all problems together:
   - the target table exists;
   - its Delta table id is the recorded one. A dropped and recreated table restarts its
     version numbers, so the recorded version would point at the wrong table;
   - the recorded version is still in the Delta log;
   - every data file of the recorded version still exists, i.e. was not vacuumed.

   Any failure means `FAILED_VALIDATION`: nothing is changed and the lock is released.
5. **Check for a no-op.** If every feed is already exactly at its recorded state (same
   table id, same schema, same data files), it logs `NO_OP` and returns
   `status = NO_OP`. No table changes and no hold is set.

   Restoring the latest restore point right after the run that created it is therefore
   a no-op, and the log says so: "no restoration is required". The check looks at the
   tables themselves, not just at whether this is the newest restore point. The newest
   restore point can still need restoring, for example when a later run failed after
   changing some feeds. Reporting a no-op then would leave that failed run's partial
   writes in place.
6. **Record `STARTED`**, with the previous and target states, before any change.
7. **Restore feed by feed**, in feed id order:
   - `RESTORE TABLE <target> TO VERSION AS OF <recorded version>`;
   - verify that the table now has the recorded version's schema and data files;
   - record `FEED_RESTORED`.

   A feed already in that state, for example after a resume, is recorded as
   `FEED_SKIPPED_ALREADY_RESTORED`.
8. **If any feed fails, roll back:** every feed this execution already restored is
   restored to its previous version and verified, and the result is recorded.
   - Rollback succeeds: `ROLLED_BACK`. The lock is released and `restore()` raises
     `RESTORE_FAILED_ROLLED_BACK`. The system is back where it started.
   - Rollback fails: `FAILED_INCONSISTENT`. The lock stays `RESTORE_INCONSISTENT` and
     `restore()` raises `RESTORE_FAILED_INCONSISTENT`, listing each feed's current
     state. Runs are refused until `resume_restore()` or `rollback_restore()` succeeds.
9. **Finish.** When every feed is restored and verified, it records `COMPLETED` with the
   resulting versions and sets the lock to `RESTORE_HOLD`.

Feeds configured now but missing from the restore point are not touched. They are
logged at WARNING and listed in the result. Feeds in the restore point that are no
longer configured are still restored: the restore point records their tables.

### Consistency guarantees and limits

- **No atomicity across tables.** Delta Lake has no transaction spanning several
  tables, and handu-flow does not claim one. Each feed's restore is atomic on its own,
  because it is a single Delta commit.
- **What handu-flow guarantees instead:**
  - everything is validated before the first change;
  - nothing else runs meanwhile (the lock);
  - a midway failure is rolled back automatically;
  - a restore is reported `COMPLETED` only after every feed is restored and verified;
  - an inconsistent state is never left unlocked: runs are refused until it is resolved;
  - every step is in the append-only audit trail.
- **Restoring never deletes history.** `RESTORE` adds a new commit, so:
  - the state before the restore stays reachable (`rollback_restore`, or restoring a
    later restore point);
  - later restore points stay restorable until their files are vacuumed.
- **The lock only binds handu-flow.** It is honoured by handu-flow processes using the
  same staging schema and `system_name`. Other writers to the target tables are not
  stopped, but the table id and file checks detect what they did to a table.
- **The lock relies on Delta's optimistic concurrency.** Your storage must support safe
  concurrent Delta commits. Local disk, HDFS, ADLS and GCS do. Amazon S3 needs a Delta
  LogStore with a locking backend, such as DynamoDB.

## After a restore

- **Processing is held.** `run()` loads nothing and returns `success=False` with stage `LOCKED` until you
  call `release_restore_hold()`. This stops a scheduled run from immediately reloading
  the data you just rolled back.
- **The next run reprocesses.** Each target's `handuflow.sourceVersion` is restored
  along with its data, so the next run picks up from the restored state:
  - `FULL_LOAD` feeds reload their source;
  - incremental feeds re-apply source changes made since that point.

  If the source itself was the problem, fix it before releasing the hold.
- **Downstream incremental feeds** read a restored upstream target. Their change
  range then contains a `RESTORE` commit, so they compare snapshots instead of
  reading the change feed (see `load-types.md`).

## Retention: how far back you can restore

A recorded version can only be restored while two things are still true:

1. **Its log entry still exists.** Delta keeps log entries for
   `delta.logRetentionDuration` (default 30 days).
2. **Its data files still exist.** VACUUM deletes files that later commits replaced
   once they are older than the retention period. handu-flow vacuums each target after
   every load with `feed_meta.vacuum_hours` (default 168, i.e. 7 days).

So a restore point stays restorable for at least the **smallest `vacuum_hours`** among
its feeds, counted from the next change to each table, and never longer than the log
retention. To keep N days of restore points:

- set `vacuum_hours` to at least `24 × N` on every feed;
- set `delta.logRetentionDuration` on every target to at least `interval N days`.
  Loads raise it to `vacuum_hours` themselves when it is shorter (Delta requires the
  log retention to be at least the VACUUM retention), so the first point is enough.

Both availability conditions are checked before any restore. Use
`list_restore_points(check_availability=True)` to see what can still be restored.

## Configuration

An optional section in `config.ini`:

```ini
[RESTORE]
; Create restore points at the end of successful runs (default true).
enabled = true
; Minutes after which a RUN lock left by a crashed run expires (default 720).
run_lock_timeout_minutes = 720
```

With `enabled = false`, runs create no restore points. They still take the system lock,
so a run never overlaps a restore. `restore()` and the other restore calls still work on
existing restore points.
