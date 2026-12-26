# Code audit

Scope: `src/handuflow` (122 Python files at the end), tests, docs, packaging, `configurator/`.
Base: commit `b66cac0` on `dev`. All line references are to the working tree after the fixes.

Method: the lead read the load strategies, lease, dispatcher, planner, housekeeping, orchestrator,
run guard, data quality and configurator code. Three specialists (data correctness; Spark
performance and concurrency; QA, security and repository) probed a frozen copy of the base commit.
The lead reviewed each finding, wrote the fixes, and wrote a regression test for each behaviour fix.

"Reproduced" means wrong behaviour was seen by running the original code.

## Findings

| ID | Severity | Finding | Reproduced | Status |
|---|---|---|---|---|
| A-01 | P0 | After a run with a `delta.appendOnly` target, the lease's child session stayed active. The caller's later Delta appends carried its transaction id and Delta skipped them silently (3 rows written, 0 stored). | yes | fixed, `lease.py` `commit_empty` |
| A-02 | P0 | `INCREMENTAL_CDC`, `SCD_TYPE_2`: a field added to `enforce_schema` stayed `NULL` for all existing rows; the load reported success. | yes | fixed, `incremental.py` `_check_columns_loaded` |
| A-03 | P0 | Same load types: a column dropped, loaded without, and added again kept its old values. Also when a field left `enforce_schema` and came back. | yes | fixed, same check and `handuflow.staleColumns` |
| A-04 | P0 | Same load types: a struct, array or map field dropped and added again kept its old values, as did a column with a dot in its name and one dropped by `REPLACE COLUMNS`. | yes | fixed, `_check_column_identity` |
| A-05 | P1 | A stage using every task slot starved the lease renewal. A healthy load failed with `HF-LOAD-024`, on every retry. | yes | fixed, `TargetLease.check` renews first |
| A-06 | P1 | Leases taken first expired while the run waited for a later target. | yes | fixed, the heartbeat starts with the first acquire |
| A-07 | P1 | One thread renewed all leases in turn, so hundreds of targets outlast the lease; one hanging renewal blocked all. | yes | fixed, up to 8 at once |
| A-08 | P2 | One thread and one concurrent load per feed, without limit (500 feeds: 500 loads). | yes | fixed, `[ORCHESTRATION] max_parallel_feeds` |
| A-09 | P2 | `threshold: .nan` passed validation, and the check could then never fail. | yes | fixed |
| A-10 | P2 | `range_check` with `spark_timestamp_format` was an hour off around a clock change, wrong before 1582, and failed for `0001-01-01` and `9999-12-31`. | yes | fixed |
| A-11 | P2 | Quality checks failed for a column name with a dot (or read a struct field of that path), and `duplicate_check` failed for a column called `count`. | yes | fixed |
| A-12 | P2 | After a source `VARCHAR(n)` was widened, every incremental load with a longer value failed with a raw Java error. | yes | fixed, `_widen_text_columns` |
| A-13 | P2 | The `MERGE` of the keyed load types failed for a column name with a dot. | yes | fixed, quoted assignments |
| A-14 | P2 | `FULL_LOAD` reported `UNCHANGED` after `enforce_schema` changed. | yes | fixed |
| A-15 | P2 | `log_retention_days` above about 739,000 stopped every run after the first with `OverflowError`. | yes | fixed |
| A-16 | P2 | An unreadable feed file or an impossible date gave "unexpected error" without the file name; `HF-VALIDATION-064` was never raised. | yes | fixed |
| A-17 | P2 | Each quality check scanned its table two or three times; `duplicate_check` joined the table to itself. | yes | fixed, one aggregation |
| A-18 | P2 | Every keyed load shuffled all keys of the target to check a few changed ones. | yes | fixed, semi join first |
| A-19 | P3 | A range bound of `.inf` made the load report invalid JSON. | by reading | fixed |
| A-20 | P3 | Feed validation messages did not name the file, although the user guide said so. | yes | fixed |
| A-21 | P3 | Six unreferenced private methods and one dataclass. | reference search | removed |
| A-22 | P3 | `Orchestrator` could not use a custom storage provider. | by reading | fixed, `Orchestrator(..., storage_provider=...)` |
| A-23 | P3 | `enforce_schema` `nullable: false` was not enforced. | yes | fixed, enforced before the target is written (owner's decision) |
| A-24 | P3 | A QA test blocked both task slots and waited for a commit that needed one: minutes of waiting, timeouts. | yes | test fixed |

The specialists rated A-02 to A-04 P1. The lead raised them to P0, because the target silently
stays wrong while the run reports success.

## Items that were open after the first round

All are fixed.

| ID | Severity | Item | Fix |
|---|---|---|---|
| O-01 | P2 | A stage that outlasted the lease let another run take over a healthy run's target. | The renewal is a commit on the driver that needs no Spark task (`driver_commit.py`). Where Delta's transaction class cannot be used, it is renewed with SQL as before. |
| O-02 | P3 | A source `VARCHAR(n)` changed to `STRING` did not widen the target. | The target follows if it took its limit from the source. A limit the owner set stays. |
| O-03 | P3 | `SCD_TYPE_2` read the validity columns of the whole history on every load. | Only read when the file statistics cannot rule a problem out. |
| O-04 | P3 | A load read the target's whole retained history to count its rows. | Reads only the new commits. |
| O-05 | P3 | Quality checks on one table did not share scans. | `null_check`, `not_blank_check` and `range_check` share one. |
| O-06 | P3 | A check column in another letter case was refused. | Accepted, as in Spark. |
| O-07 | P3 | Every error while reading a Delta version meant "no version". | Only a missing table does; others stop the load (`HF-LOAD-009`). |
| O-08 | P3 | Relative links in `README.md` did not work on PyPI. | Absolute links, with a test. |
| O-09 | P3 | 133 evidence files were tracked under `artifacts/`. | 130 removed (owner's decision), see `CHANGELOG_AUDIT.md`. |

## Findings of the independent review of these fixes

A second group of reviewers tried to break the fixes above. Each finding was confirmed by another
reviewer and then fixed. The main ones:

| Severity | Finding | Status |
|---|---|---|
| P1 | `INCREMENTAL_CDC`, `SCD_TYPE_2`: after a `CHAR(n)` source column became `VARCHAR` or `STRING`, blank-padded values stayed; a changed key got a second row. | fixed, the load is refused with a recovery |
| P1 | `range_check` compared wrongly when the session's `spark.sql.timestampType` is `TIMESTAMP_NTZ`. | fixed |
| P2 | A lease renewal that landed after the release could make a free target look held. | fixed, a release is final for its epoch |
| P2 | A partition column with a dot in its name failed. | fixed |
| P3 | Messages about `enforce_schema` with special characters in a name, a logger registered globally, three tests that could pass without testing anything, documentation gaps. | fixed |

The full regression, and a look at its result, found two more. Both were made by fixes of this
audit and never released:

| | Finding | Now |
|---|---|---|
| P2 | The check for `CHAR(n)` columns read the last loaded source version on every keyed load. Delta refuses to read a version older than 7 days, so a source that changes rarely would have been refused. | read only when a commit may have changed a type, and then from the Delta log, which has no such limit |
| P2 | A `FULL_LOAD` with a `target.format` other than `delta` (it writes Delta anyway) reported version -1, and the run failed after the load. | the version is read as Delta |

## New feature: system restore

`src/handuflow/restore/` (contract: `docs/restore.md`). It reuses the leases of the runs instead of
a lock of its own.

Four independent reviewers looked at it (data correctness, state after crashes, fit with the rest,
untested cases), and a second agent tried to refute each finding. Every finding was real, and all are
fixed. None was ever released. The severity is the higher one of the two opinions.

| | Finding | Now |
|---|---|---|
| P0 | A first version of the `APPEND_LOAD` fix below added rows the source does not hold, when the version loaded last was itself a restore. | such a range is compared by snapshots |
| P1 | After a restore, `APPEND_LOAD` behind an `INCREMENTAL_CDC` target added updated rows a second time. | it leaves out the commits the restore took back |
| P1 | An `APPEND_LOAD` feed added after the restore point added rows twice after the restore. | the restore is refused, with a way out |
| P1 | A restore that waited for a hanging lease renewal could overwrite the table of the run that took the lease over. | the lease is verified again right before the `RESTORE` |
| P1 | Two environments with one system name and staging schema shared restore points and the hold. | both also depend on `environment` |
| P2 | `undo_restore()` that waited for another restore undid that one, in part. | `HF-RESTORE-009`, nothing changed |
| P2 | After a second restore was rolled back or undone, the first could not be undone. | undo goes back restore by restore |
| P2 | In-commit timestamps enabled after the point made newer points and the undo unusable. | the commit is also recognised by its content |
| P2 | A run could report a restore point that Delta had not stored (a transaction id in the session). | the write is confirmed |
| P2 | A run that had lost a lease without noticing could still record a restore point. | the target's log is read first |
| P2 | Times were wrong with `spark.sql.timestampType = TIMESTAMP_NTZ`. | fixed column type |
| P2 | A target that cannot hold a lease was found only in the middle of a restore. | the check reports it |
| P2 | Nothing said that a source no longer keeps the changes since the restore point. | `warnings` of the check and the result |
| P3 | Unreadable restore metadata gave a raw Spark error; the report blamed the lease stage for a hold; the hold named the wrong restore after an undo. | fixed |

Three cases without a test were found as well; each has one now.

Because these fixes changed how loads go on after a restore, two new reviewers looked at the fixes
alone. A second agent confirmed three findings and refuted one (long restores holding up lease
renewals; the number of parallel restores was lowered from 8 to 6 anyway):

| | Finding | Now |
|---|---|---|
| P1 | While any feed file could not be read, the check for `APPEND_LOAD` feeds that would add rows twice was skipped. | the restore is refused until the files can be read |
| P1 | A partitioning that the restore took back blocked a chained `APPEND_LOAD`, and the recovery its error names added updated rows again. | commits a restore took back are not read at all |
| P2 | The same with a column type that the restore took back. | the same fix |

The browser check of the load report found one more: the new stage "Restore hold" broke the row of
stages into two lines, and a printed diagram did not fit its page. Fixed (P3).

## Found while preparing 1.1.0

Found by trying the examples and guides, by running the tests with Delta Lake 4.2, and by a last
independent review, whose serious findings a second agent repeated. "Released" says whether 1.0.1 has
the defect too, judged from the code; 1.0.1 itself was not run.

| | Finding | Released | Now |
|---|---|---|---|
| P0 | `APPEND_LOAD` repeated rows when it ran between the `RESTORE` commit of a system restore and the end of that restore: the commits taken back were read all the same. | no | only the commits in force are read, also when the `RESTORE` is the newest one |
| P1 | A source that is not Delta (CSV, Parquet, a view of one) was loaded with its old rows by every later run of one Spark session, with success. | yes | refreshed once per run, before the checks |
| P1 | The same for such tables in the SQL of a `custom_selection`. | yes | the same |
| P1 | The same in a `custom_check` or `dependency_datasets`: bad rows passed, or good runs stopped. | yes | the same |
| P1 | The same, in spite of the refresh, when the session had cached the table. | yes | its folder is refreshed too, which rebuilds the cache |
| P2 | Delta Lake 4.2 (not supported): `NULL` in the partition column after the source was partitioned anew between two loads. | yes | the change feed is read in parts, each with its own partitioning |
| P2 | Delta Lake 4.2: the same when another writer did it while the load ran. | yes | the same |
| P2 | `INCREMENTAL_CDC`, `SCD_TYPE_2` stopped with `HF-LOAD-017` when the source was newly partitioned by a key column. | yes | the snapshots are compared |
| P2 | `validate_restore_point()` could call a target that was dropped and created again restorable. | no | the table id is compared |
| P3 | The load report showed the wrong key and `data_written`, and "Loaded" where nothing was new. | no | fixed |

For the Delta 4.2 cases a move of the partitioning in the moment between the check and the read stays
possible there. Delta 4.5 is not affected.

## Architecture notes

- The exception hierarchy and all existing error codes are unchanged. Codes were added: `HF-CONFIGURATION-008`, `-009` and
  `HF-RESTORE-001` to `-009`; `RestoreError` is a new subclass of `DataFlowError`.
- A failed feed stops all later waves, including unrelated feeds. This is documented behaviour.
- There is no atomicity across target tables.
