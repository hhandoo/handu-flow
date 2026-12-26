# Defect register

Sources: the testers' and the independent verifiers' records in `evidence/agent_reports/` (removed from the repository since; see the git history) (IDs `C..` and `NEW-..`) and the defects found while fixing them (`L-..`). Titles describe the behaviour of the first tested version, not of today's code. Severity is the verifier's, the highest one when areas differ; the severities of `L-..` were set by the author of the fix.

Severity: **P1** wrong or lost data, or a guarantee broken, in a realistic case; **P2** wrong data in a rare case, or a serious failure; **P3** limited impact.

## Summary

| Severity | Confirmed | Fixed | Open |
|---|---|---|---|
| P0 | 0 | 0 | 0 |
| P1 | 10 | 10 | 0 |
| P2 | 40 | 40 | 0 |
| P3 | 56 | 56 | 0 |

Another 18 suspected defects were examined and rejected (last section).

## Open defects

None that is confirmed. The four that were open on 2026-12-24 (C29 map part, C40,
NEW-adversarial-2, NEW-adversarial-3) are fixed; their tests ran as expected failures before
and now pass as ordinary tests. "No open defect" means none is known, not that none exists.

Limits that remain by design are in `docs/load-types.md` and in
`FINAL_ENTERPRISE_READINESS_REPORT.md` (in the git history; the current state is in `audit_reports/PRODUCTION_READINESS.md`).

## Confirmed defects

| ID | Severity | State | Defect as first found |
|---|---|---|---|
| C01 | P1 | fixed | Feeds under a feed_configuration sub-folder named like LOGGING.log_directory_name skip every validation rule but are loaded |
| C24 | P1 | fixed | Re-run after an interrupted run plus a source RESTORE leaves the target different from the source at V |
| C25 | P1 | fixed | Duplicate keys across commits: loaded silently, or a live key is deleted |
| C27 | P1 | fixed | Every change-feed read failure becomes CHANGE_FEED_UNAVAILABLE, and its documented recovery (drop the target) destroys APPEND_LOAD history |
| C30 | P1 | fixed | Overlapping APPEND_LOAD runs both pass the __x_source_version guard and append the same range twice |
| C02 | P2 | fixed | One target spelled two ways (catalog omitted, blank, or inside the namespace list) is not detected as one target |
| C03 | P2 | fixed | Feeds in symlinked sub-folders are validated but never loaded; the run reports COMPLETED |
| C04 | P2 | fixed | FULL_LOAD feed whose target is its own source passes validation and overwrites the source |
| C05 | P2 | fixed | Target format 'Delta'/'DELTA' passes validation but step 8 compares the format case-sensitively |
| C10 | P2 | fixed | Identifiers are wrapped in backticks without escaping; a backtick plus comment rewrites DROP, DDL and DataFrameWriter targets; the documented normalisation is not implemented |
| C13 | P2 | fixed | Feed files are re-read and re-discovered after validation |
| C15 | P2 | fixed | custom_check passes when sql_query_full_dataset returns 0 rows, discarding the failing rows from sql_query_fail_dataset |
| C16 | P2 | fixed | custom_selection and custom_check execute any statement (DDL/DML) eagerly; a FULL_LOAD target is overwritten with the statement result; a check that DROPs a table passes |
| C17 | P2 | fixed | DQ table resolution reads a different table than the loader (environment 'local', fallback to namespace.name, multi-level namespaces truncated) |
| C18 | P2 | fixed | PRE_LOAD checks are not pinned to the source version the load pins; rows committed in between are loaded unchecked |
| C19 | P2 | fixed | not_blank_check trims only U+0020; tab, newline, CR, VT, FF, NBSP, ideographic and other Unicode spaces pass |
| C20 | P2 | fixed | range_check with spark_timestamp_format on native TIMESTAMP/TIMESTAMP_NTZ (and DATE with a time format) parses cast(col AS STRING) and gives false failures |
| C26 | P2 | fixed | A removed source column fails the APPEND_LOAD as CHANGE_FEED_UNAVAILABLE whenever the range also holds an older-schema commit |
| C29 | P2 | fixed | Row hash depends on spark.sql.jsonGenerator.ignoreNullFields and on map entry order |
| C33 | P2 | fixed | APPEND_LOAD LoadResult reports the previous target commit's numOutputRows when its own append is empty (APPEND_LOAD side of C33) |
| C41 | P2 | fixed | partition_columns compared case-sensitively: every load rewrites the whole target |
| C47 | P2 | fixed | OPTIMIZE WHERE / ZORDER built from unescaped YAML values: quote breaks the load after commit, predicate widening, backslash mis-match, comment injection in zorder |
| C48 | P2 | fixed | (FULL_LOAD side) FULL_LOAD reloads on metadata-only source commits |
| C50 | P2 | fixed | enforce_schema casts silently turn invalid values into NULL or wrapped numbers (ANSI off); with ANSI on they surface as raw Spark errors, not HF-LOAD-005 |
| C54 | P2 | fixed | Wave threads do not inherit the caller's Spark local properties (scheduler pool, job group, description) |
| C59 | P2 | fixed | Log retention purge follows symlinks out of the log tree, breaks every run on a symlinked day folder, and purges outside the project before validation |
| C60 | P2 | fixed | Every log write goes through shared predictable <tmp>/handuflow: taken path loses all logging, foreign-owned dir is used, temp copies world-readable |
| NEW-adversarial-1 | P2 | fixed | __x_row_hash is non-deterministic for MAP columns with BINARY, ARRAY or STRUCT keys: every load creates spurious SCD2 versions or CDC rewrites |
| NEW-adversarial-2 | P2 | fixed | Distinct invalid UTF-8 STRING values hash identically, so an update between them is silently lost |
| NEW-adversarial-4 | P2 | fixed | A TIMESTAMP_NTZ column added to the source makes every later APPEND/CDC/SCD2 load fail with a raw DeltaTableFeatureException |
| NEW-cdc-1 | P2 | fixed | Source RENAME COLUMN (column mapping): the renamed column is NULL in the target for rows not changed since the rename |
| NEW-full-1 | P2 | fixed | feed_meta.vacuum_hours is ignored: VACUUM uses Delta's default 7-day retention |
| NEW-security-3 | P2 | fixed | A target name ending in a SQL comment lets two feeds write the same table, getting past TARGET_WRITTEN_BY_SEVERAL_FEEDS |
| NEW-spark_delta-2 | P2 | fixed | A source column removed through Delta column mapping fails every later incremental load with HF-LOAD-012 |
| C06 | P3 | fixed | depends_on cycles and self-dependencies are not rejected by validation |
| C07 | P3 | fixed | config.ini problems raise ConfigurationError before validation; STAGING_LAYER values are never validated; a UTF-8 BOM is accepted by the configurator but rejected by validation |
| C09 | P3 | fixed | Misspelled or unknown optional keys are silently ignored |
| C11 | P3 | fixed | The logger is keyed only by system_name: concurrent runs with the same system_name swap log files, and system_name 'root' takes over the host's root logger |
| C12 | P3 | fixed | DataQualityManager reads feed YAML with builtin open(), bypassing the StorageProvider |
| C14 | P3 | fixed | DataQualityManager.run() silently returns [] for an unknown run_type |
| C31 | P3 | fixed | Working column names __hf_rank / __hf_is_upsert / __hf_compare_hash collide with business columns |
| C32 | P3 | fixed | Key column named `count` fails with AMBIGUOUS_REFERENCE |
| C34 | P3 | fixed | SCD2 validity timestamps come from the driver wall clock with no ordering check; an earlier clock corrupts the intervals |
| C35 | P3 | fixed | spark.sql.files.ignoreMissingFiles=true hides vacuumed change data; updates are lost and progress moves forward |
| C37 | P3 | fixed | FULL_LOAD of a recreated source fails SOURCE_VERSION_REGRESSED (lower version) or is reported UNCHANGED (id unreadable) instead of reloading |
| C38 | P3 | fixed | Initial FULL_LOAD records the handuflow properties in a separate ALTER commit, not in the data commit |
| C39 | P3 | fixed | FULL_LOAD ignores target.format; a non-delta format silently skips progress recording |
| C40 | P3 | fixed | FULL_LOAD custom_selection SQL is not pinned to V, and change detection ignores tables joined in the SQL |
| C43 | P3 | fixed | Snapshot comparison fails with ENFORCE_SCHEMA_MISMATCH when an enforce_schema field was added after L |
| C44 | P3 | fixed | APPEND_LOAD snapshot comparison fails on MAP columns with a raw AnalysisException |
| C46 | P3 | fixed | An unreadable snapshot at L is reported as a raw Spark error or SOURCE_UNREADABLE instead of CHANGE_FEED_UNAVAILABLE |
| C51 | P3 | fixed | Unbounded driver work per load: full source history read on every incremental load |
| C53 | P3 | fixed | A strategy that returns a non-LoadResult is counted as a successful load and dependents run |
| C56 | P3 | fixed | Different targets can map to the same staging table; one feed's rows are loaded into another feed's target |
| C58 | P3 | fixed | Log handlers re-read and rewrite the whole file on every record (O(n^2) I/O); the rotating log loses lines across processes |
| C62 | P3 | fixed | YAML alias amplification accepted: a non-scalar where value passes validation and is expanded by str() |
| C63 | P3 | fixed | SECURITY.md trust model does not name what configuration authors can actually do |
| C66 | P3 | fixed | Re-running the PyPI upload after a partial upload fails; the PyPI pre-check fails open on HTTP errors |
| C68 | P3 | fixed | sdist ships a test that needs the pruned examples/ directory |
| C70 | P3 | fixed | Importing with PySpark but without delta-spark gives a bare ModuleNotFoundError |
| C71 | P3 | fixed | ValidationError documented as public API but not exported |
| C72 | P3 | fixed | Release accepts a version lower than the latest tag |
| C73 | P3 | fixed | Mutable action refs, including the PyPI publisher in the id-token job |
| NEW-adversarial-3 | P3 | fixed | Row hash depends on spark.sql.legacy.timeParserPolicy: under LEGACY, dates in the 1582-10-05..14 gap collide, causing spurious versions and lost updates |
| NEW-adversarial-5 | P3 | fixed | DUPLICATE_KEY reporting crashes with a raw ValueError when the duplicated key holds TIMESTAMP 0001-01-01 |
| NEW-adversarial-6 | P3 | fixed | APPEND_LOAD snapshot comparison (EXCEPT ALL) changes -0.0 to 0.0 in appended rows |
| NEW-adversarial-7 | P3 | fixed | An empty-string STRING partition value is stored as NULL in partitioned targets |
| NEW-dq-1 | P3 | fixed | range_check with numeric bounds on a STRING column holding non-numeric text aborts with a raw Spark NumberFormatException |
| NEW-dq-2 | P3 | fixed | custom_check reports negative passed_rows/pass_pct and fail_pct > 100 when the fail query is not a subset of the full query |
| NEW-dq-3 | P3 | fixed | custom_check SQL that fails during execution escapes as a raw Spark exception instead of SQL_QUERY_ERROR |
| NEW-dq-4 | P3 | fixed | range_check compares DECIMAL columns with float bounds as DOUBLE, misclassifying high-precision values next to a bound |
| NEW-failure-2 | P3 | fixed | A step-8 partitioning failure escapes as a raw AnalysisException |
| NEW-failure-3 | P3 | fixed | A parquet target carrying handuflow properties is reported as loaded (UNCHANGED, target_version -1) |
| NEW-failure-4 | P3 | fixed | A Spark failure inside a POST_LOAD check escapes Orchestrator.run as a raw PythonException |
| NEW-security-1 | P3 | fixed | log_directory_name with '../' writes the run log outside the project directory |
| NEW-security-2 | P3 | fixed | log_file_name with '../' places the log file outside the dated log folder |
| NEW-spark_delta-1 | P3 | fixed | INCREMENTAL_CDC LoadResult counts come from the latest target commit, not the load's MERGE |
| NEW-validation-1 | P3 | fixed | Duplicate YAML mapping keys are silently resolved (last one wins) |
| NEW-validation-2 | P3 | fixed | Target identifiers Spark cannot create (dot, hyphen, space, !) pass validation |
| NEW-validation-3 | P3 | fixed | enforce_schema decimal types Spark cannot represent pass validation |
| NEW-validation-4 | P3 | fixed | enforce_schema with a duplicate field name passes validation |

## Found while fixing

| ID | Severity | State | Defect | Regression test (under `tests/`) |
|---|---|---|---|---|
| L-1 | P1 | fixed | Staging table: rows written to a load's staging table by another writer could be loaded into the target | `lease_loads/test_foreign_staging.py`, `test_staging_windows.py` |
| L-2 | P1 | fixed | C48, second part: after the change feed was read in segments, an upstream partitioning change made a downstream `APPEND_LOAD` append every row again, without an error (development builds only, never released) | `spark_delta/test_qa_spark_delta_partitioning.py` |
| L-3 | P2 | fixed | A missing or corrupt source file was left out silently when the session sets `ignoreMissingFiles` / `ignoreCorruptFiles` | `lease_loads/test_staging_windows.py` |
| L-4 | P3 | fixed | An empty `BINARY` partition value and the text `__HIVE_DEFAULT_PARTITION__` were stored as NULL | `adversarial/test_qa_adversarial_partitions.py` |
| L-5 | P2 | fixed | Fenced writes ran in a child session without the caller's Spark settings (development builds only) | `lease_loads/test_child_session_settings.py` |
| L-6 | P3 | fixed | The text check of custom SQL took exponential time on many blanks after a `;` (development builds only) | `unit/test_load_strategy_sql_text.py` |
| L-7 | P3 | fixed | A refused restore of one session setting left the other one changed (development builds only) | `unit/test_session_settings.py` |
| L-8 | P2 | fixed | `APPEND_LOAD` appended every row again after a repartitioning of its source by hand, when that was the first commit of the range or changed columns as well | `spark_delta/test_qa_spark_delta_partitioning.py` |
| L-9 | P1 | fixed | With the target lease on, a feed that reads another feed's target took lease commits for new data: a chained `FULL_LOAD` was loaded again by every run, and an `APPEND_LOAD` behind it appended all rows again (development builds only, never released) | `full/test_qa_full_chain.py`, `unit/test_housekeeping.py` |
| L-10 | P2 | fixed | Delta's change feed also returns some timestamps before 1900 changed (by up to an hour, once by a day), depending on the time zone of the JVM; they were loaded like that | `adversarial/test_qa_feed_values_append.py` |
| L-11 | P3 | fixed | A valid text that spells out how the row hash writes an invalid one had the same hash (development builds only) | `adversarial/test_qa_feed_values.py` |
| L-12 | P2 | fixed | An incremental load whose first commit to read was older than the source's `delta.deletedFileRetentionDuration` failed with "run the load again", which never helped; so did a snapshot comparison and an `APPEND_LOAD` that needs the last loaded version. The error now names the setting and the way out, without losing anything | `adversarial/test_qa_source_older_than_retention.py` |
| L-13 | P1 | fixed | With a `NOT NULL` `DATE` column holding days from 1582-10-05 to 1582-10-14, keyed loads could delete or miss such rows, and `APPEND_LOAD` could append 1582-10-15 instead (development builds only) | `adversarial/test_qa_gap_dates_not_null.py` |
| L-14 | P2 | fixed | Text or `BINARY` that is not valid UTF-8 in a partition column was stored as other bytes; a keyed target partitioned on its key could get a row twice | `adversarial/test_qa_adversarial_partitions.py` |
| L-15 | P2 | fixed | `APPEND_LOAD` could append a copied row in place of the inserted one, or miss a row in a snapshot comparison, when two rows differ only in the type of a value inside a `VARIANT` | `adversarial/test_qa_append_variant_types.py` |
| L-16 | P2 | fixed | `custom_selection` read the latest version of every table when the query held a repeated table name, or when a table's columns changed after the run noted its version (development builds only) | `full/test_qa_full_selection_pins.py` |
| L-17 | P3 | fixed | After an upgrade from 1.0.1, a column added to a source with a `MAP` column made every touched row count as changed | `adversarial/test_qa_map_hash_of_older_release.py` |
| L-18 | P2 | fixed | A source with a column `DEFAULT` could not be loaded by any load type: the staging table took over the default and Delta refused it. Nothing was written | `adversarial/test_qa_source_column_defaults.py` |
| L-19 | P1 | fixed | `INCREMENTAL_CDC` and `SCD_TYPE_2` missed an update that changed only the type of a value inside a `VARIANT`; the load succeeded and the target kept the old value, also after a snapshot comparison | `adversarial/test_qa_variant_type_changes.py` |
| L-20 | P2 | fixed | A source with a space or one of `,;{}()=` in a column name (Delta column mapping) could not be loaded by any load type. The same for a partition column whose name needs quotes, and with the change data feed on by default. Nothing was written | `adversarial/test_qa_source_column_names.py` |
| L-21 | P3 | fixed | Load report (new in this version): a run interrupted during the load showed feeds that had loaded as "Not loaded"; failed maintenance, and a lease lost after the commit, looked as if nothing was written; durations were wrong when the clock changed; checks of moving sources were marked wrongly | `unit/test_reporting.py` |
| L-22 | P2 | fixed | Load report: after a change of `[OUTBOUND] directory_name`, the old report folder stopped every run at validation | `unit/test_reporting.py` |
| L-23 | P3 | fixed | Load report page: a slow click on a block at the edge, Enter after dragging, printing, links between feeds with one identifier | `ui/check_report.mjs` |
| L-24 | P3 | fixed | `.gitignore` or `.git` in the project folder stopped every run at validation | `unit/test_reporting.py` |
| L-25 | P3 | fixed | Two runs of one project that start together: both purge the same expired log folder and one stops with `LOGGER_ERROR` before it loads anything; both create the day's log folder and one loses its first log line | `unit/test_log_folder_races.py`, `integration/platform/storage/test_delete.py` |

## Examined and rejected

Refuted, documented behaviour, or a mistake in the test. The reasons are in the verifiers' records.

| ID | Verdict | Suspicion |
|---|---|---|
| C08 | not a defect | Validation reports only the first error, with no file or field |
| C21 | refutation confirmed | Every check passes on an empty dataset; an emptied source empties a FULL_LOAD target with DQ green |
| C22 | refutation confirmed | NULL/NaN semantics of duplicate_check, range_check and null_check are undocumented |
| C23 | refutation confirmed | POST_LOAD checks run only after all waves, so dependents copy rows that fail the upstream's checks |
| C28 | refutation confirmed | A NULL_KEY / DUPLICATE_KEY commit keeps failing every run after the source is fixed |
| C36 | not a defect | Feeds whose source is another feed's target are refused with RESERVED_COLUMN although the docs describe chaining |
| C42 | not a defect | With a RESTORE anywhere in L+1..V, APPEND_LOAD drops inserted-then-removed rows, appends updated rows, and omits the not-append-only WARNING |
| C45 | not a defect | A step-8 maintenance failure after the commits is never retried; later runs report UNCHANGED success |
| C49 | not a defect | Adding a nested struct field is refused as SCHEMA_CHANGE_INCOMPATIBLE for APPEND_LOAD, INCREMENTAL_CDC and SCD_TYPE_2 |
| C52 | not a defect | A wave failure does not tell the caller which feeds already committed; only the first failed feed (sorted order) is chained as __cause__ |
| C55 | not a defect | A feed reading another feed's target without depends_on runs in the same wave; the result depends on thread timing, with no warning |
| C57 | not a defect | Orchestrator.run() exposes no per-feed results (counts, versions, modes, committed feeds) |
| C61 | not a defect | sql_file not confined to the project (absolute, '../', symlink); file contents echoed into log file, stdout and exception |
| C64 | not a defect | Dev CI skips the integration and packaging suites; push runs cancelled by later pushes |
| C65 | not a defect | Release workflow publishes without running unit/integration tests on the released commit |
| C67 | test bug | Compatibility claims: PySpark '4.1 - 4.x' / pyspark<5 contradicted by delta-spark 4.5.0's pyspark<=4.3.0 |
| C69 | not a defect | Packaging tests miss sdist leakage (uat_test/, .claude/, reports/, ...) |
| NEW-failure-1 | not a defect | A failed log write is swallowed and the run still reports success |
