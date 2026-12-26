---
title: "Restore several Delta tables together to a past run"
description: "Put all target tables of a pipeline back to the state after an earlier run, together or not at all, and undo it if it was the wrong one."
---

# System restore points

After a run that loaded every feed, handu-flow records the state of all target tables
together. You can later put them all back to that state with one call. This page explains
what is recorded, how a restore runs, what it guarantees and how far back you can go.

```python
from handuflow import Orchestrator

hf = Orchestrator(spark, "/path/to/project")
result = hf.run()
result.restore_point_id            # 'HFRP-…', or None when none was recorded

for point in hf.list_restore_points():      # newest first
    print(point.restore_point_id, point.created_at, point.failed_checks)

check = hf.validate_restore_point("HFRP-…") # changes nothing
check.restorable, check.problems

hf.restore("HFRP-…", initiated_by="nightly support")
# Look at the tables. Runs load nothing yet.
hf.release_restore_hold(released_by="nightly support")
# or, instead of releasing: go back to the state before the restore
hf.undo_restore()

for event in hf.restore_history():
    print(event.sequence, event.event_time, event.event, event.initiated_by)
```

## What a restore point covers

The **target table of every feed** of the run: its rows, schema, partitioning and
handu-flow's own table properties, which hold the progress of the load. It does not cover:

- **Sources.** They belong to the systems that feed handu-flow. A source that is the target
  of another feed is covered as that target.
- **Staging tables.** Every load writes them anew.
- **Table properties you set yourself.** Delta puts those back as well, as part of its
  `RESTORE`; handu-flow does not check them.

A restore point is a row of metadata. It copies no data: it relies on the old versions that
Delta keeps (see [How far back](#how-far-back-you-can-restore)).

## When a run records one

| The run | Restore point |
|---|---|
| Loaded every feed (or found nothing new), all checks passed | Yes |
| Loaded every feed, a post-load check failed | Yes; `failed_checks` says how many. `run()` still returns `success=False` |
| A feed failed, or validation or a pre-load check stopped the run | No |
| `[RESTORE] enabled = false` | No |

It is recorded at the very end, while the run still holds the leases of its targets, so no
other handu-flow run can be writing them. If it cannot be recorded, the run logs an error and
returns `restore_point_id=None`; the loads and the result of the run are not affected.

## How a restore runs

1. **Leases.** It takes the [lease](load-types.md) on every target of the restore point and on
   the restore history. While a run or another restore holds one, it is refused with
   `HF-LOAD-023` (or waits, with `[LOAD_LEASE] wait_seconds`), and nothing is changed.
2. **Check every table before changing any.** The recorded version must still be in the Delta
   log, must be the same commit (a table that was dropped and created again starts at version
   0 again), and every one of its data files must be readable. The table must be able to hold
   a lease. All problems are reported together in `HF-RESTORE-003`, and nothing is changed.
3. **Nothing to do?** If every table is in the recorded state already, the result is `NO_OP`
   and runs are not held.
4. **Put runs on hold**, and record the state of every table before the restore.
5. **Restore the tables**, several at a time, each with one Delta `RESTORE`. Each is then
   compared with the recorded state: table id, schema, partitioning, handu-flow's properties,
   number of files and bytes.
6. **Record `COMPLETED`.** Runs stay on hold.

If a table cannot be restored in step 5, all of them are put back to the state before the
restore, and `restore()` raises `HF-RESTORE-004`. If that fails too, it raises
`HF-RESTORE-005` and runs stay on hold.

A target that does not exist any more is a problem, unless no configured feed writes it: then
it is skipped with status `SKIPPED`. Feeds that were added after the restore point are left
alone and named in `feeds_not_covered`.

One such feed stops the restore: an `APPEND_LOAD` that has already loaded, directly or through
other feeds, from a table that goes back. It would append the rows a second time when they come
back. Drop its target, so that the next run loads it in full, or take the feed out of the
project (and drop its target before you add it again). For the same reason a restore is refused
while a feed file of the project cannot be read. handu-flow cannot see an `APPEND_LOAD` of **another** system that reads a restored
target: do the same there yourself.

`warnings` (of the check and of the result) name feeds whose next load will probably fail,
because the source no longer keeps the changes since the restore point. They do not stop the
restore. Look at them before you release the hold: until then `undo_restore()` goes back.

### After a restore: the hold

`run()` loads nothing and returns `success=False`, stage `RESTORE_HOLD` and error code
`HF-RESTORE-001`, until you call `release_restore_hold()`. Otherwise the next scheduled run
would load again at once what you have just taken back.

After the release, the next run goes on from the restored state: the progress of each load
went back together with its rows. It therefore **loads again everything the sources gained
since the restore point**. If a source was the cause, correct it before you release the hold.

`undo_restore()` puts every table back to its state before the last restore. It is possible
until the hold is released. If you restored twice while runs were on hold, the first
`undo_restore()` takes back the second restore, and the next one the first.

### When a restore is interrupted

If the process dies, runs stay on hold and the tables may be in different states. Call
`restore()` again, with the same or another restore point, or `undo_restore()`. Both start
from the tables as they are, and `undo_restore()` still knows the state before the first
attempt. The leases of a dead process expire by themselves (`[LOAD_LEASE] duration_seconds`
plus `skew_allowance_seconds`).

`release_restore_hold()` refuses to release the hold of an unfinished restore
(`HF-RESTORE-007`). `force=True` does it anyway, and leaves the tables as they are.

## What is guaranteed, and what is not

- Delta has no transaction over several tables, so **other readers can see some tables
  restored and others not yet** while a restore works. Each table changes in one commit.
- A restore is reported as `COMPLETED` only when every table was restored and compared.
- A mix of states never goes unnoticed: runs are on hold from before the first change until
  the tables are in one state again.
- A restore deletes nothing. It is a new commit, so newer restore points can still be
  restored after it.
- **Only handu-flow respects the leases and the hold.** Other writers are not stopped. If one
  commits to a table while it is being restored, Delta refuses the restore of that table; it
  is tried again up to ten times. What such a writer added is then taken back with the rest.
- With `[LOAD_LEASE] enabled = false` a restore still takes its leases, but runs do not look
  at them. You must then make sure that no run is active during a restore. The hold works
  all the same.
- Each `[DEFAULT] system_name` and `environment` has its own restore points and its own hold,
  also in a shared staging schema. Two projects that share the staging schema must therefore
  differ in one of the two. If you rename either, the earlier restore points, and a hold, are
  no longer seen. A restore point is refused when no feed of the project writes any of its
  targets.
- A target that sets `delta.setTransactionRetentionDuration` cannot hold a lease, so it cannot
  be restored until you unset it. `validate_restore_point()` says so.
- A change feed shows a restore as deletes and inserts. handu-flow's own incremental feeds
  that read a restored table do not take these for changes (see [load-types.md](load-types.md)).

## How far back you can restore

A recorded version can be restored while Delta still has:

1. **its log entry**: `delta.logRetentionDuration`, 30 days by default;
2. **its data files**: VACUUM removes files that newer versions no longer use after the
   retention period. handu-flow vacuums each target after a load with
   `feed_meta.vacuum_hours` (168 by default, 7 days).

So with the defaults you can go back about **7 days**. For N days, set `vacuum_hours` to at
least 24 × N on every feed, and `delta.logRetentionDuration` on the targets if N is above 30.
The **sources** must keep their changes as long: the next run loads what they gained since the
restore point. If they no longer do, that load fails (`warnings` tells you before).

A restore point is not removed when it can no longer be restored; `validate_restore_point()`
tells you whether it can.

## Metadata tables

Both are Delta tables in the staging schema (`[STAGING_LAYER]`). handu-flow creates them when
it first needs them, and only ever adds rows. They hold no rows of your feeds.

- `t_system_restore`: one row per restore point, with the version and state of every target.
- `t_system_restore_history`: one row per event, with the state of every table before and
  after, who started it, and whether runs are on hold.

**Do not delete the history while runs are on hold**: the hold is recorded there. If it exists
but cannot be read, runs stop with `HF-RESTORE-008` instead of loading.

| Event | Meaning | Runs on hold |
|---|---|---|
| `STARTED`, `UNDO_STARTED` | Tables are about to change | Yes |
| `COMPLETED` | Every table is restored | Yes |
| `UNDONE`, `ROLLED_BACK` | Every table is back in its earlier state | As before the restore |
| `INCOMPLETE` | Not every table could be put back | Yes |
| `HOLD_RELEASED` | `release_restore_hold()` | No |
| `NO_OP`, `REFUSED` | Nothing was changed | Unchanged |

Rights: restore needs the right to modify every target, and runs need to create tables in the
staging schema, which they need anyway.

## Settings and errors

```ini
[RESTORE]
; Record a restore point after each run that loaded every feed (default true).
enabled = true
```

Errors are raised as `RestoreError`, a `DataFlowError`, with the codes `HF-RESTORE-NNN` in
[ERROR_CODES.md](ERROR_CODES.md).
