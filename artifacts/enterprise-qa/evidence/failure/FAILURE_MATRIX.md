# Failure injection matrix: handu-flow 1 x Delta 4.5 x Spark 4.3

Area: failure injection and recovery for FULL_LOAD, APPEND_LOAD, INCREMENTAL_CDC,
SCD_TYPE_2 and the Orchestrator. Tests: `tests/qa/failure/`. JUnit:
`artifacts/enterprise-qa/evidence/failure/junit.xml`.

How the tests work:

- Oracle: the source snapshot at the pinned version V, read with Delta time travel, plus
  plain Python. SCD2 history is computed by `expected_scd2_history`. `__x_row_hash` is
  recomputed with `hashlib` over sorted-key JSON. No handu-flow internals are used.
- Each test compares the full row multisets on the business columns, the metadata
  columns (`__x_load_type`, `__x_run_id`, `__x_source_version`, SCD2 flags/epochs),
  `handuflow.*` properties, Delta history operations, staging contents and the
  LoadResult counts.
- Faults are injected with `monkeypatch` and removed before the retry:
  - patched handu-flow methods;
  - a patched `SparkSession.sql`;
  - a nondeterministic Python UDF that fails, raises ENOSPC, or SIGKILLs the driver and
    the JVM inside a Spark task.
- Hard deaths run in child `python -c` processes. Each child has its own Spark, its own
  warehouse and its own Derby metastore. Only one JVM runs at a time.
- There is no atomicity across tables (ARCHITECTURE.md), and none is assumed.

Legend:

- Committed: new target Delta commits made by the failed attempt.
- Left: the state the failed attempt leaves behind.
- Retry: the fault is removed and the load runs again. "= oracle" means:
  - target equals the snapshot at V;
  - one data commit and one progress commit;
  - the LoadResult counts equal the oracle;
  - no duplicate keys, no lost rows;
  - SCD2 history is exact;
  - the run ids and `__x_source_version` are as expected.
- Dup / Loss / SCD2: whether duplicates, data loss or SCD2 history corruption were seen.

## In-process faults, all four load types

| # | Fault point (how injected) | Committed by the failed attempt | Left behind | Reported as | Retry | Dup / Loss / SCD2 | Test |
|---|---|---|---|---|---|---|---|
| 1 | Before staging is created (`LoadStrategy._build_staging_layer` raises) | nothing | target unchanged (versions, props L, rows); previous staging table untouched (initial load's change set, `qa-initial`) | the injected error, unchanged | = oracle | no / no / no | `test_qa_failure_staging.py::test_fault_before_staging_creation[*]` |
| 2 | During the staging write: ENOSPC in a task (`_write_staging` frame + UDF) | nothing | target unchanged; **no staging table** (dropped, not recreated) | Spark error whose chain contains "No space left on device" | = oracle | no / no / no | `test_qa_failure_staging.py::test_storage_exhausted_during_staging_write[*]` |
| 3 | After staging completed (`_target_prep` raises) | nothing | target unchanged; staging holds this load's complete change set (`qa-failed`) | injected error | = oracle | no / no / no | `test_qa_failure_target_write.py::test_fault_after_staging_completed[*]` |
| 4 | During the target write: a task of the FULL overwrite / APPEND append / CDC & SCD2 MERGE fails | nothing (Delta commit atomic) | target unchanged; staging complete | Spark error (PythonException / SparkException) with the task message | = oracle | no / no / no | `test_qa_failure_target_write.py::test_task_failure_during_target_write[*]` |
| 5 | During the create of an initial load (task fails) | nothing; **no target registered**; orphan files in the location | staging complete | Spark error | initial load = snapshot, properties in the creating commit (no separate ALTER for incremental types) | no / no / no | `test_qa_failure_target_write.py::test_task_failure_while_creating_the_target[*]` |
| 6 | While recording table properties (step 7: the `ALTER TABLE ... SET TBLPROPERTIES` statement raises) | the data commit (CTAS-replace / WRITE / MERGE) | rows already = oracle at V; `handuflow.sourceVersion` still L; step 8 not run (no VACUUM statement); staging = change set | injected error | FULL: reload (n,n,0,0,n). APPEND: appends nothing (0 inserted/written). CDC/SCD2: no-op MERGE (own commit, 0/0/0/0). Then one ALTER to V; rows keep the first attempt's run id | no / no / no | `test_qa_failure_progress.py::test_progress_fault_after_data_commit_then_rerun_is_exact[*]` |
| 7 | C33 crash side: LoadResult of the re-run after #6 | no-op MERGE **is** a Delta commit | n/a | n/a | counts are the re-run's (read, 0, 0, 0, 0): **C33 refuted** | n/a | `test_qa_failure_progress.py::test_rerun_after_progress_fault_reports_what_its_own_commit_did[INCREMENTAL_CDC/SCD_TYPE_2]` |
| 8 | During OPTIMIZE (`zorder_by` names a missing column) | data + progress (V) | no OPTIMIZE commit; VACUUM not run; staging present | DataFlowError HF-LOAD-007 OPTIMIZE_FAILED, `__cause__` = Spark error | source unchanged, so the re-run is UNCHANGED (no commits). **The fixed OPTIMIZE never runs (C45)** | no / no / no | `test_qa_failure_maintenance.py::test_optimize_failure_after_commit_is_reported_with_its_code[*]`, `::test_failed_optimize_is_applied_once_the_command_is_fixed[*]` (fails) |
| 9 | During VACUUM (`VACUUM` statement raises) | data + progress (V) | target = oracle at V | DataFlowError HF-LOAD-008 VACUUM_FAILED, cause = injected, context feed/target/vacuum_hours | UNCHANGED; **VACUUM not retried (C45)** | no / no / no | `test_qa_failure_maintenance.py::test_vacuum_failure_after_commit_is_reported_with_its_code[*]`, `::test_failed_vacuum_runs_again_on_the_next_successful_run` (fails) |
| 10 | Partitioning in step 8 (`partition_columns: [nme]` typo, added after the initial load) | data + progress (V) | target unpartitioned | **raw AnalysisException** (no code, no feed) (NEW-failure-2) | after the fix (`[name]`): UNCHANGED, **target stays unpartitioned (C45)** | no / no / no | `test_qa_failure_maintenance.py::test_partitioning_failure_after_commit_is_reported_as_a_handuflow_error` (fails), `::test_partitioning_is_applied_once_the_partition_columns_are_fixed` (fails) |
| 11 | Target `format: Delta` / `DELTA` (C05) | data + progress | VACUUM never runs; later unchanged runs report UNCHANGED success | **raw ValueError** "Partitioning/OPTIMIZE is only supported for Delta tables" from step 8 | every changed-source run fails again after committing | no / no / no | `test_qa_failure_format_case.py::*` (5 fail, 1 passes and records the facts) |
| 12 | Concurrent source commit inside step 5 (after V is pinned) | the load's own data + progress at V | target = oracle at V; counts = oracle at V | n/a (success) | the next run picks up V+1 (`__x_source_version` V+1 for that key; SCD2 history over three snapshots exact) | no / no / no | `test_qa_failure_concurrent_source.py::test_commit_during_the_load_is_left_for_the_next_run[*]` |

## Invalid Delta table state and missing history

| # | State | Load types | Committed | Reported as | Recovery | Test |
|---|---|---|---|---|---|---|
| 13 | `handuflow.sourceVersion` unset, or `'x7'` (not an integer) | APPEND/CDC/SCD2 | nothing; staging unchanged | TARGET_NOT_MANAGED HF-LOAD-014, reason names the property | drop target -> INITIAL = snapshot V | `test_qa_failure_table_state.py::test_source_version_property_removed_or_garbled[*]` |
| 13b | same | FULL | a reload | success | target = snapshot V, sourceVersion V | same |
| 14 | `handuflow.sourceVersion` = V+5 (ahead of the source) | all | nothing | SOURCE_VERSION_REGRESSED HF-LOAD-010, context source_version = V | drop target -> INITIAL | `test_qa_failure_table_props.py::test_source_version_property_ahead_of_the_source[*]` |
| 15 | `handuflow.loadType` changed to another type | all (incl. FULL) | nothing | LOAD_TYPE_MISMATCH HF-LOAD-013, context target_load_type | n/a | `test_qa_failure_table_props.py::test_load_type_property_changed_or_removed[*-other_type]` |
| 16 | `handuflow.loadType` unset | APPEND/CDC/SCD2: refused (TARGET_NOT_MANAGED); FULL: replaces, loadType FULL_LOAD | nothing / reload | as stated | as stated | `...[*-unset]` |
| 17 | Target dropped and recreated as parquet (no properties) | APPEND/CDC/SCD2: TARGET_NOT_MANAGED, parquet rows untouched; FULL: replaced with a Delta table = snapshot V | nothing / reload | as stated | n/a | `test_qa_failure_table_parquet.py::test_target_replaced_by_a_parquet_table[*]` |
| 18 | Parquet target carrying copied `handuflow.*` properties (empty, source unchanged) | CDC | nothing | **success, UNCHANGED, target_version = -1** (NEW-failure-3) | n/a | `test_qa_failure_table_parquet.py::test_parquet_target_carrying_handuflow_properties_is_not_reported_as_loaded` (fails) |
| 19 | Missing Delta history: source commit files before V deleted after a checkpoint at V | APPEND/CDC/SCD2 | nothing | CHANGE_FEED_UNAVAILABLE HF-LOAD-012 with missing_versions | drop target -> INITIAL | `test_qa_failure_source_history.py::test_change_feed_range_missing_from_the_source_history[*]` |
| 19b | same | FULL | reload (RELOAD) | success | target = snapshot V | same |
| 20 | C46a: RESTORE in L+1..V, and one data file of snapshot L (not in V) removed | CDC | nothing | **raw Py4JJavaError (FAILED_READ_FILE.FILE_NOT_EXIST) from the staging write**, expected HF-LOAD-012 | n/a | `test_qa_failure_source_history.py::test_partly_vacuumed_old_snapshot_fails_with_change_feed_unavailable` (fails) |
| 21 | C46b: RESTORE in L+1..V, and commits up to L cleaned after a checkpoint (snapshot L not time-travellable) | CDC | nothing | **SOURCE_UNREADABLE HF-LOAD-009**, expected HF-LOAD-012 (whose message gives the recovery) | n/a | `test_qa_failure_source_history.py::test_old_snapshot_without_its_commit_log_fails_with_change_feed_unavailable` (fails) |

## Orchestrator

| # | Fault | Committed | Reported as | Re-run | Test |
|---|---|---|---|---|---|
| 22 | Wave 0 = A (CDC) + B (SCD2), wave 1 = C (FULL, depends on B); B's VACUUM fails | A fully loaded (no cross-table atomicity); B data + progress; C not created | `LoadExecutionError` HF-DISPATCH-002 (DataFlowError, HanduflowError), context wave 0 / feeds [fb], failed_results [fb], `__cause__` = HF-LOAD-008 whose `__cause__` = injected; log has "[Wave 0] Feed failed: fb" and "Loading failed, terminating workflow: [HF-DISPATCH-002]"; no "[Wave 1] Starting feed: fc"; no POST_LOAD | COMPLETED; C loaded; A and B histories unchanged (UNCHANGED) | `test_qa_failure_orchestrator.py::test_failed_wave_reports_the_feed_error_and_keeps_finished_feeds` |
| 23 | POST_LOAD null_check fails (a source row with NULL name) | the load | `RunResult(False, POST_LOAD_CHECKS, "[1] post-load data quality check(s) failed, the loads are not undone.")`; ERROR log with group/check/counts and "did not complete, stopped at stage [POST_LOAD_CHECKS]" | same result again, no new commit; after the source fix -> COMPLETED | `...::test_failed_post_load_check_reports_the_stage_and_keeps_the_loads` |
| 24 | A Spark task fails inside the POST_LOAD null_check's count | the load | **raw PythonException out of `Orchestrator.run`** (NEW-failure-4); expected a RunResult(POST_LOAD_CHECKS) or a HanduflowError (HF-DATA-QUALITY-013 exists) | COMPLETED | `...::test_post_load_check_that_cannot_execute_is_reported_as_a_handuflow_error` (fails) |
| 25 | Read-only log directory (`chattr +i logs/`) | the load (correct) | **RunResult success, no log file**; only stderr "--- Logging error ---" (NEW-failure-1) | n/a | `...::test_run_with_an_unwritable_log_directory_is_not_reported_as_logged` (fails) |
| 26 | Log storage ENOSPC (`LocalStorageProvider._write`) for the whole load stage | the load (correct) | success; the log keeps the records written before and after the fault, every line is whole; the load-stage records are lost silently (see NEW-failure-1) | n/a | `...::test_log_storage_exhausted_during_the_load_keeps_earlier_log_and_data_intact` |

## Process death and lost Spark resources (child processes)

| # | Fault | Committed by the dead or failed run | Reported as | Re-run in a new process | Test |
|---|---|---|---|---|---|
| 27 | SIGKILL of the driver and the JVM from a task of the FULL_LOAD overwrite, then `os._exit` | nothing (history, props L, rows = initial); staging from step 5 present; orphan data files only | process exit -9 | = oracle (RELOAD) | `test_qa_failure_process_death.py::test_death_during_the_target_write_then_rerun_in_a_new_process[FULL_LOAD]` |
| 28 | same, during the APPEND_LOAD append | nothing | -9 | = oracle, no duplicates | `...[APPEND_LOAD]` |
| 29 | same, during the SCD_TYPE_2 MERGE | nothing | -9 | = oracle, SCD2 history exact | `test_qa_failure_process_death_keyed.py::test_death_during_the_scd2_merge_then_rerun_in_a_new_process` |
| 30 | CDC target `_delta_log` read-only (filesystem permission failure of a warehouse sub-folder) | nothing (commit file could not be created) | raw Py4JJavaError: FileNotFoundException `.../_delta_log/.0000...3.json.<uuid>.tmp (Operation not permitted)` | = oracle | `...::test_read_only_target_log_folder_fails_the_load_without_a_commit` |
| 31 | `SparkSession.stop()` between steps 5 and 6 | nothing | raw Py4JJavaError (SparkException INTERNAL_ERROR) | = oracle | `...::test_spark_session_stopped_during_the_load_fails_it_without_a_commit` |

## Candidates

- **C05 reproduced.** Target `format` `Delta`/`DELTA` passes validation (case-insensitive)
  but fails in step 8, which compares the format case-sensitively
  (`_enforce_partitioning`, `_optimize_table`). The failure is a raw ValueError raised
  after the data and progress commits.
- **C45 reproduced.** When step 8 fails after steps 6 and 7 committed, nothing retries
  it. The source is unchanged, so the next run returns UNCHANGED before step 8:
  - a fixed OPTIMIZE never runs;
  - a VACUUM that failed is not retried;
  - fixed partition_columns are never applied.

  Every one of those runs reports success.
- **C46 reproduced** (two variants). A snapshot at L that can no longer be read is
  reported as a raw Spark file-not-found error, or as SOURCE_UNREADABLE, instead of
  CHANGE_FEED_UNAVAILABLE.
- **C33 (crash side) refuted.** In Delta 4.5 a MERGE that changes nothing still writes
  its own commit, so `_last_commit` reads the re-run's metrics.

## New defects

- NEW-failure-1: a failed log write is swallowed and the run still reports success
  (`StorageFileHandler.emit` passes it to `handleError`).
- NEW-failure-2: a failure in step-8 partitioning is not a HanduflowError.
- NEW-failure-3: a parquet target that carries handuflow properties is reported as
  loaded (UNCHANGED, target_version -1).
- NEW-failure-4: a Spark failure while a POST_LOAD check runs escapes
  `Orchestrator.run` as a raw pyspark exception.
