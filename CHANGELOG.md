# Changelog

All notable changes to handu-flow are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

Releases are cut by `.github/workflows/release.yml`, which requires a
`## [MAJOR.MINOR.PATCH]` section below and uses it as the GitHub Release notes. Before
starting a release, rename `Unreleased` to the version and date.

## [Unreleased]

### Changed

- The documentation says how to install the conda package, which Anaconda.org has since 1.3.0.

## [1.3.0] - 2027-01-01

This release prepares handu-flow for conda. How the library loads data has not changed since 1.1.0.

### Added

- A recipe, tests and a workflow for a conda package. The package is published to Anaconda.org
  separately, after this release. PySpark and delta-spark are not part of it: install them with
  `pip install "handu-flow[spark]"`. See `docs/CONDA_PACKAGING.md`.

### Changed

- The desktop app now has the version of the release it comes with: 1.3.0 follows configurator 0.2.1.
  The app itself has not changed.

## [1.2.1] - 2026-12-26

This release adds a package of the desktop app. The library is the same as in 1.2.0.

### Added

- The desktop app (configurator 0.2.1) comes as a Debian package too, for Debian 12, Ubuntu 22.04
  and later. The `tar.xz` stays for other Linux systems. If you installed the app of 1.2.0 with
  `./install.sh`, run `./install.sh --remove` first, and connect your AI applications again
  afterwards, because the app is then in another folder.

## [1.2.0] - 2026-12-26

This release is about the desktop app. How the library loads data has not changed since 1.1.0.

### Added

- The desktop app (configurator 0.2.0) is built for macOS and Linux as well as Windows.
- The app exports a project's configuration as a zip file.
- The app is an MCP server: Claude Code, Claude Desktop and other AI applications can read, check
  and change a project's configuration. Each change is checked by handu-flow's validation first,
  and the previous version of the file is kept.
- The documentation says what the name means, the Framework for Lakehouse Orchestration and
  Workflows, and has an About page.

### Changed

- The desktop app has a new design. It draws its own title bar, splash screen, dialogs, lists and
  hints and uses none of the system's.
- The first log line of a run names the framework in the order of its name.

### Fixed

- The desktop app for Windows of 1.1.0 (configurator 0.1.0) ended at once instead of opening its
  window. The Python package was not affected.

## [1.1.0] - 2026-12-26

### Added

- Python 3.12 is supported (it was 3.13 or newer).
- `examples/`: five small programs that run on your computer, and notebooks for Databricks (Azure,
  Google Cloud, AWS) and Microsoft Fabric, which have not been run on those platforms yet.
- **System restore.** Each run that loaded every feed records a restore point
  (`RunResult.restore_point_id`). `Orchestrator.restore()` puts all targets back to it
  together, or none: every table is checked first, and a failure is rolled back. Afterwards
  runs load nothing (`RunStage.RESTORE_HOLD`, `HF-RESTORE-001`) until
  `release_restore_hold()`; `undo_restore()` goes back to the state before. Also
  `list_restore_points()`, `validate_restore_point()`, `restore_history()`, `RestoreError`
  and `HF-RESTORE-001` to `009`. See `docs/restore.md`. **Runs now write a small metadata
  table,** `t_system_restore`, to the staging schema; the first restore adds
  `t_system_restore_history`.
- `[RESTORE]` section of config.ini (`enabled`; invalid values raise `HF-CONFIGURATION-009`).
- `[ORCHESTRATION]` section of config.ini with `max_parallel_feeds` (default 32, 1 to 256;
  invalid values raise `HF-CONFIGURATION-008`).
- Target property `handuflow.staleColumns` (`INCREMENTAL_CDC` and `SCD_TYPE_2`).
- `Orchestrator(..., storage_provider=...)` reads the project folder, and writes its logs and
  reports, with your own `StorageProvider`.
- **Load report.** Every run writes `outbound/<date>/<run id>/load_report.html` to the project
  folder: a zoomable diagram of all feeds with their source, target, checks, changed rows and
  errors, tables, a timeline, and the versions in use beside the supported ones.
  `load_report.json` has the same facts. It is written after the loads and never fails a run.
  See `docs/RUN_REPORT.md`.
- `[OUTBOUND]` section of config.ini (`enabled`, `directory_name`; invalid values raise
  `HF-CONFIGURATION-007`), `RunResult.report_path`, `Orchestrator.report_path` and
  `CheckResult.feed_identifier`.
- `LoadExecutionError.completed_results`: every feed that ran before a failure.
- `ValidationResult.error_code`, and `RunResult.error_code` for a failed validation.
- `docs/USER_GUIDE.md`, from installing to production, and a logo.
- `configurator/`: a desktop app (Windows, WebView2) that guides you through `config.ini`
  and the feed files and checks them with handu-flow's own validation, without Spark or
  Java. It is not part of the wheel or the sdist: each GitHub Release carries its installer
  and a zip (not signed), with `SHA256SUMS.txt` for all files.
- A GitHub Release names the Spark, Delta Lake, Java and Python versions it was tested
  with in its title and notes, and has a pip constraints file with all exact versions.
- `ValidationError` and its catalog `ValidationErrors` are exported from `handuflow`, as
  `docs/API_REFERENCE.md` already documented.
- Errors `HF-LOAD-021` `CHANGE_FEED_READ_FAILED` and `HF-LOAD-022` `CONCURRENT_LOAD`
  (both recoverable).
- Target property `handuflow.nextLoadMode`.
- `HF-VALIDATION-106` / `HF-VALIDATION-107`: a source or target catalog, namespace or
  name with a backtick inside it is rejected (a name such as ``tgt` --x`` was read by
  Spark as `tgt` and could write another feed's target).
- `HF-VALIDATION-108`: a feed whose target is its own source table is rejected (a
  `FULL_LOAD` of such a feed replaced its source).
- Error `HF-DATA-QUALITY-016` (`INVALID_RUN_TYPE`).
- Validation errors `HF-VALIDATION-109` (`CONFIGURATION_STAGING_LAYER_MISSING`),
  `HF-VALIDATION-110` (`CONFIGURATION_STAGING_LAYER_VALUE_INVALID`), `HF-VALIDATION-111`
  (`FEED_CONFIGURATION_UNKNOWN_KEY`), `HF-VALIDATION-112` (`FEED_META_DEPENDS_ON_CYCLE`),
  `HF-VALIDATION-113` (`TARGET_NAME_INVALID`) and `HF-VALIDATION-114`
  (`FEED_SPECS_SCHEMA_FIELD_NAME_DUPLICATE`).
- `ValidationError` accepts a `detail` context value that is appended to its message
  (code and `error` unchanged); the new rules use it to name the offending key, cycle,
  name or field.
- `[LOAD_LEASE]` section of config.ini (`enabled`, `duration_seconds`, `wait_seconds`,
  `poll_seconds`, `skew_allowance_seconds`, `history_window`, `commit_margin_seconds`,
  `acquire_margin_seconds`; invalid values raise `HF-CONFIGURATION-006`) and the
  per-feed `feed_meta.lease_wait_seconds`.
- `RunStage.LOAD_LEASE` (the run stopped because another run holds a target's lease,
  `HF-LOAD-023`; nothing was loaded), `RunResult.error_code`, and
  `HF-VALIDATION-115` for an invalid `feed_meta.lease_wait_seconds`.
- `handuflow.break_target_lease(spark, table, reason)` and
  `handuflow.lease_status(spark, table)` for operators.
- Errors `HF-LOAD-023` `TARGET_LEASE_HELD`, `HF-LOAD-024` `TARGET_LEASE_LOST`,
  `HF-LOAD-025` `TARGET_LEASE_UNSUPPORTED`, `HF-LOAD-026` `SOURCE_CHANGED_SINCE_CHECKS`
  and `HF-DATA-QUALITY-017` `SOURCE_CHANGED_DURING_CHECK`.
- `LoadResult` fields `lease_epoch`, `lease_waited_seconds`, `lease_taken_over_from`
  and `lease_commits` (defaulted).

### Changed

- **`enforce_schema` enforces `nullable: false`.** A load that would write `NULL` to such a
  field fails with `ENFORCE_SCHEMA_MISMATCH` (`HF-LOAD-005`) before the target is written; it
  used to load the `NULL`. **Before upgrading,** look for feeds with `nullable: false` whose
  source holds `NULL` in that field, and correct the source or write `nullable: true`. Rows
  already in a target are not checked.
- A target column that took its `VARCHAR(n)` or `CHAR(n)` limit over from the source gets the
  longer limit, or `STRING`, when the source column did. A limit you gave the target yourself
  stays.
- `INCREMENTAL_CDC` and `SCD_TYPE_2` stop with `SCHEMA_CHANGE_INCOMPATIBLE` when a `CHAR(n)`
  source column became `VARCHAR` or `STRING`. They kept the blank-padded values: a changed key
  got a second row and a deleted one stayed. Set `handuflow.nextLoadMode` once, as the error says.
- A Delta history that cannot be read stops the load: `SOURCE_UNREADABLE` (`HF-LOAD-009`) for
  the source. Every such error was taken for "no version" before, which reloaded a target, or
  left the progress of a load that reported success unrecorded.
- The `null_check`, `not_blank_check` and `range_check` of a table share one scan.
- `SCD_TYPE_2` no longer reads the validity times of the whole target on every load, and no
  load reads the target's whole history to count its rows.
- At most 32 feeds of a wave load at once; there was no limit before.
- Every quality check reads its table once instead of two or three times. The change set of
  a keyed load no longer shuffles all keys of the target.
- `custom_check` queries must be exactly one read-only query each. A statement (`DROP`,
  `DELETE`, `INSERT`, ...), which used to run, is refused before anything runs:
  `HF-DATA-QUALITY-018`. (QA C16)
- A load with an empty `STRING` or `BINARY` value, or the text
  `__HIVE_DEFAULT_PARTITION__`, in a partition column fails with `HF-LOAD-030` before the
  target is written. Delta stored it as `NULL`, so the target silently
  differed from the source. (QA NEW-adversarial-7)
- A load fails on a missing or corrupt source file also when
  `spark.sql.files.ignoreMissingFiles` or `ignoreCorruptFiles` is on; the rows of that
  file were left out silently.
- Importing `handuflow` with PySpark but without delta-spark raises an `ImportError`
  that names delta-spark and the install command, instead of a bare
  `ModuleNotFoundError`.
- Release workflow: the PyPI pre-check fails closed when PyPI cannot be reached, a
  re-run after a partial upload skips files already published, a version must be above
  the latest release tag, and every GitHub Action is pinned to a commit SHA.
- A feed YAML key that is not part of its section (CONFIGURATION.md lists them) is
  rejected with `HF-VALIDATION-111`, with the key, the file and the closest known key in
  the message. Misspelled optional keys such as `depend_on`, `composit_key`,
  `enforce_shema`, `parition_columns` or `target.catalogue` used to be dropped silently,
  so the feed loaded without its dependency, key, schema or partitioning. (QA C09)
- A feed YAML mapping that has the same key twice (two `target` blocks) is invalid YAML,
  `HF-VALIDATION-065`; PyYAML kept the last block silently. (QA NEW-validation-1)

### Fixed

- **A source whose partitioning changed between two loads.** `APPEND_LOAD` with Delta Lake 4.1 or 4.2
  (older than the supported 4.5) appended rows with NULL in the partition column, without an error,
  when handu-flow had partitioned the source anew since the last load, and so did every incremental load
  type when another writer did it during the load. The change feed is now read in
  parts, each with its own partitioning. With every Delta version, `INCREMENTAL_CDC` and `SCD_TYPE_2`
  stopped with `HF-LOAD-017` (null key) when a source was newly partitioned by a key column; they now
  compare the source snapshots.
- **A source that is not a Delta table, loaded several times in one Spark session.** Spark remembers
  the list of its files, so a later `FULL_LOAD` loaded the old rows and reported success. The same
  held for such tables in the SQL of a `custom_selection`, a `custom_check` (bad rows passed, or good
  runs stopped) and `dependency_datasets`. Each run now refreshes them, and views of them, once before
  its checks, also when the session cached them.
- `validate_restore_point()` reported a target that was dropped and created again as restorable when
  the commits of the two tables looked the same. `restore()` found it only after its first change, and
  rolled back.
- The load report showed `primary_key` for a feed that uses `composite_key`; `load.data_written` was
  `false` for every successful load; and a failed `POST_LOAD` check of a target without new rows was
  shown as "Loaded, check failed" (now "Nothing new, check failed").
- Deleting a folder that another process deletes at the same time no longer stops halfway with
  Python 3.12.
- **Rows the caller wrote after a run could be lost.** After a run with a `delta.appendOnly`
  target, the Spark session of the lease stayed the active one. Later Delta appends through
  `SparkSession.getActiveSession()` carried its transaction id, and Delta skipped them
  without an error.
- **`INCREMENTAL_CDC` and `SCD_TYPE_2` left old or missing values in a column** without an
  error in three cases: a field added to `enforce_schema`, a column dropped and added again
  with a load in between, and a struct field dropped and added again. These loads now fail
  with `SCHEMA_CHANGE_INCOMPATIBLE` before anything is written; set `handuflow.nextLoadMode`
  to load the column. If one of these cases happened to you with an earlier release, set the
  property once: the target may still hold the wrong values.
- `FULL_LOAD` reported `UNCHANGED` after `enforce_schema` was changed; it now reloads.
- A long stage that used every task slot, or a long wait for another target, cost a healthy
  run its lease (`HF-LOAD-024`), on every retry. The lease is now renewed from the first
  acquire on, several targets at once, and again before a commit when too little is left. A
  renewal no longer needs a Spark task, so another run cannot take the lease over during the
  stage either.
- A quality check on a column written in another letter case than the table's was refused
  with `COLUMN_NOT_FOUND`.
- The links of the README did not work on PyPI.
- A load failed on every run after a source `VARCHAR(n)` was given a larger limit.
- `INCREMENTAL_CDC` and `SCD_TYPE_2` failed for a column name with a dot.
- A check with `threshold: .nan` could never fail. It is rejected (`HF-VALIDATION-094`).
- `range_check` with `spark_timestamp_format` was an hour off around a clock change in the
  driver's time zone, wrong before 1582, and failed for `0001-01-01` and `9999-12-31`.
- Quality checks failed for a column name with a dot, and `duplicate_check` for a column
  called `count`.
- `log_retention_days` above about 739,000 stopped every run after the first.
- A feed file that cannot be read gives `HF-VALIDATION-064`, and an impossible date
  `HF-VALIDATION-065`, instead of "unexpected error". Feed validation messages name the file.
- The load report could not be opened when a range bound was `.inf`.

- Of two runs of one project that started together, one could stop with `LOGGER_ERROR` before it
  loaded anything, because both deleted the same expired log folder, or lose its first log line.
- An incremental load of a source whose first commit to read is older than the source's
  `delta.deletedFileRetentionDuration` (7 days unless set) failed with
  `CHANGE_FEED_READ_FAILED` and "run the load again", which never helped, and the snapshot
  comparison failed the same way. It is `CHANGE_FEED_UNAVAILABLE` now, and the reason and
  docs/load-types.md say how to load without losing anything.
- With a `NOT NULL` `DATE` column holding days from 1582-10-05 to 1582-10-14, keyed loads
  could delete or miss such rows and `APPEND_LOAD` could append 1582-10-15 instead.
- Text (or `BINARY`) that is not valid UTF-8 in a partition column is refused with
  `PARTITION_VALUE_EMPTY` (`HF-LOAD-030`). Delta stored other bytes, and a keyed target
  partitioned on its key could get a row twice.
- Every load of a source that has a column with a `DEFAULT` failed when it wrote the staging
  table. The default is no longer copied to the staging and target tables.
- `APPEND_LOAD` could append a copied row in place of the inserted one, or miss a row in a
  snapshot comparison, when two rows differ only in the type of a value inside a `VARIANT`.
- `INCREMENTAL_CDC` and `SCD_TYPE_2` missed an update that changed only the type of a value inside
  a `VARIANT` (the string `2020-01-01` to the date), and the target kept the old value. The row
  hash now covers the types. Hashes of 1.0.1 are recognised, so nothing counts as changed after
  an upgrade.
- A source with a space or one of `,;{}()=` in a column name (Delta column mapping) could not be
  loaded by any load type.
- `partition_columns` with a name that SQL needs in quotes (`sales region`, `sales-region`) failed
  with every load type.
- Files and folders whose name starts with a dot, such as `.gitignore`, no longer stop a run when
  they are in the project folder itself.
- `custom_selection` read the latest version of every table when the query held a table name
  that Spark's parser repeats (a simple `CASE` over a subquery, `FROM t SELECT ... SELECT
  ...`), or when the columns of a table changed after the run noted its version.
- After an upgrade from 1.0.1, a column added to a source with a `MAP` column no longer makes
  every touched row count as changed.
- Changes between two texts that are not valid UTF-8, between dates or timestamps on
  1582-10-05 to 1582-10-14, and between some timestamps before 1900 (depending on the time
  zone of the JVM) were missed or loaded with a wrong value, because Delta's change feed
  alters them. Such rows are now taken from the source table.
- The same `MAP` entries in another order no longer count as a change. Delta's change feed
  returns the entries of a map in another order than the table, so a load that compared
  snapshots (after a `RESTORE`) recorded changes that were none. The row hash of a map
  whose entries were not stored sorted by key differs from the one of earlier releases.
- `custom_selection`: every Delta table the query names is read at one version, and the
  target is loaded again when any of them, the query or a view it reads changed, not only
  when the declared source did. The first run after the upgrade loads such a target once.
- In development builds with the target lease on, a feed that reads another feed's target
  took the lease's own commits for new data: a chained `FULL_LOAD` was loaded again by
  every run, and an `APPEND_LOAD` behind it appended all of its rows again. Commits that
  change no row (the lease, progress records, `VACUUM`, and a `MERGE` of handu-flow
  that changed nothing) no longer count as a change of the source, neither for
  the next load nor for the check that the source is still at the version that was checked
  (`HF-LOAD-026`).
- `APPEND_LOAD` fails with `CHANGE_FEED_UNAVAILABLE` for every commit that repartitioned
  the source by hand. When it was the first commit of a range, or changed the columns too,
  every row was appended again.
- On native Windows, validation no longer checks the log folder as if it held feeds: its
  path was compared with other separators. (Windows itself stays untested; use WSL2.)
- A `custom_selection` or `custom_check` text with many blanks after a `;` followed by
  more text could keep the run busy for hours instead of being refused.
- An `APPEND_LOAD` feed keeps working when an `APPEND_LOAD`, `INCREMENTAL_CDC` or
  `SCD_TYPE_2` feed changes the `partition_columns` of the table it reads: it skips that
  rewrite instead of failing with `HF-LOAD-012` or, in later development builds, appending
  every row again. A partitioning change by a `FULL_LOAD` feed or by something else still
  fails with `HF-LOAD-012`; docs/load-types.md, step 8, has the limits. (QA C48)
- Two overlapping first runs of a `FULL_LOAD` feed: a run whose staging table another run
  rewrote could create the target from the other run's rows and record its own source
  version, so the target stayed stale while later runs reported `UNCHANGED`. An empty
  replacement could do the same to a first load of every load type. A load now reads
  exactly its own staging commit, and plans the load again when another run replaced it.
- With `[LOAD_LEASE] enabled = false`, a first load that lost the race to create the
  target is planned again instead of failing with a raw "table already exists" error.
- A write under the target lease uses the caller's current catalog and keeps settings the
  caller unset.
- Loading a target from staging, applying `partition_columns` and `OPTIMIZE` fail on a
  missing or corrupt file, whatever `spark.sql.files.ignoreMissingFiles` and
  `ignoreCorruptFiles` say; with them on, rows could be left out silently.
- `HF-LOAD-022` (`CONCURRENT_LOAD`) carries the error of the last attempt as its cause.
- An `SCD_TYPE_2` load that waited for another run's lease takes its load time after the
  wait, so it no longer fails with `HF-LOAD-029`; that check also runs before the first
  commit to the target.
- A `FULL_LOAD` records the table id of the source version it pinned, not of a source
  recreated during the load.
- `feed_meta.lease_wait_seconds` given as text is refused by the load manager too, as
  validation (`HF-VALIDATION-115`) already did.
- An error while the run takes its target leases or pins its sources is written to the run
  log, as load errors are.
- `__x_row_hash` no longer depends on session settings: `ignoreNullFields` is passed to
  `to_json` explicitly, and `DATE`/`TIMESTAMP` values are formatted from their calendar
  fields, so `spark.sql.jsonGenerator.ignoreNullFields` and
  `spark.sql.legacy.timeParserPolicy=LEGACY` no longer create spurious updates and SCD2
  versions or hide date updates. The stored hash of every existing row is unchanged
  (pinned by `tests/integration/data_flow_manager/row_hash`), except for rows the hash
  could not identify before (below). (QA C29, NEW-adversarial-3)
- A `MAP` with `BINARY`, `ARRAY` or `STRUCT` keys hashes by value (its entries sorted by
  key); before, every read gave a new hash and every load a new SCD2 version. Strings
  that are not valid UTF-8 hash by their bytes, so an update between two such values is
  no longer lost in the hash comparison. Rows holding such values get a new hash once.
  (QA NEW-adversarial-1, NEW-adversarial-2)
- `feed_specs.enforce_schema`: a value its type cannot hold fails the load with
  `ENFORCE_SCHEMA_MISMATCH` (`HF-LOAD-005`) before the target is written, with ANSI mode
  on or off; before, it was loaded as `NULL` or as a wrapped number, or failed with a raw
  Spark error. (QA C50)
- `feed_meta.vacuum_hours` is applied: loads record it as the target's
  `delta.deletedFileRetentionDuration`, which Delta 4.5's `VACUUM` uses instead of
  `RETAIN n HOURS`; before, VACUUM kept only Delta's default 7 days. Delta requires
  `delta.logRetentionDuration` to be at least as long, so a `vacuum_hours` above the
  target's log retention (30 days by default) also raises `delta.logRetentionDuration`
  to `vacuum_hours` in the same commit; a longer log retention is never shortened.
  (QA NEW-full-1)
- `custom_selection` runs only a single read-only query; a statement is refused before it
  runs with the new `CUSTOM_SELECTION_NOT_A_QUERY` (`HF-LOAD-028`) and no longer
  changes tables or overwrites a `FULL_LOAD` target with its result. (QA C16, the
  `custom_selection` part)
- `optimize_command`: `where` columns and `zorder_by` columns are quoted identifiers and
  `where` values exact string literals, so a quote, backslash or comment can neither
  break the load nor widen the `OPTIMIZE` predicate; validation rejects `where` values
  that are not a single bounded scalar (YAML alias chains). (QA C47, C62, C10 for the
  `OPTIMIZE` and table-property SQL)
- A failure while applying `partition_columns` is raised as the new `PARTITIONING_FAILED`
  (`HF-LOAD-027`) with the feed and target, not as a raw Spark error. (QA NEW-failure-2)
- `FULL_LOAD` with a `target.format` other than `delta` records its progress (the target
  is always written as Delta), so an unchanged re-run writes nothing; the format is
  logged as a warning. (QA C39)
- `SCD_TYPE_2`: a load whose load time is not later than the target's newest validity
  time fails with the new recoverable `LOAD_TIME_NOT_AFTER_TARGET` (`HF-LOAD-029`) before
  the target is written, instead of writing versions that end before they start.
  (QA C34)
- `APPEND_LOAD`, `INCREMENTAL_CDC`, `SCD_TYPE_2`: only change data that really does not
  exist (vacuumed, not recorded, not readable across a schema change) is reported as
  `CHANGE_FEED_UNAVAILABLE` (`HF-LOAD-012`). Any other failure while reading the change
  feed or an older snapshot, such as a connection reset, is the new recoverable
  `CHANGE_FEED_READ_FAILED` (`HF-LOAD-021`), whose advice is to run again. (QA C27)
- The `CHANGE_FEED_UNAVAILABLE` recovery no longer tells you to drop `APPEND_LOAD` and
  `SCD_TYPE_2` targets, which lost appended rows and history. Set the target property
  `handuflow.nextLoadMode = 'SNAPSHOT_COMPARISON'` instead; docs/load-types.md says
  exactly what dropping a target loses when that is the only way left. (QA C27)
- `INCREMENTAL_CDC` and `SCD_TYPE_2` snapshot comparisons (a `RESTORE` in the range)
  compare the source snapshot at `V` with the target's current rows instead of with the
  source snapshot at `L`, so a re-run after an interrupted run converges to the source
  at `V`. (QA C24)
- `INCREMENTAL_CDC` and `SCD_TYPE_2` no longer delete or close live keys when a key was
  briefly held twice by the source between two loads, and refuse a key held twice at
  `V` with `DUPLICATE_KEY`: such keys are resolved from the source snapshot at `V`.
  (QA C25)
- `LoadResult` counts come from the load's own commit (the metrics the `MERGE` returns,
  the tagged append commit, version 0 of a new target), not from the latest commit of
  the target, which could be an auto compaction, another writer's commit or an earlier
  run's commit. (QA C33, NEW-spark_delta-1)
- Overlapping runs of one feed: `APPEND_LOAD` appends with Delta idempotent writes keyed
  on the target and `V`; every incremental load re-checks the target's progress before
  and after its target commit and only reads its own rows from the shared staging
  table, planning again (at most three times, then `CONCURRENT_LOAD`, `HF-LOAD-022`)
  when another run got in between. This is not a lock: see "Overlapping runs" in
  docs/load-types.md. (QA C30)
- Every feed that is loaded is validated: a feed in a folder named like
  `LOGGING.log_directory_name` (for example `feed_configuration/sales/logs/`) skipped
  every validation rule but was loaded. Only the project's own log directory is skipped
  by the directory checks now.
- Validation, the data quality checks and the loads use one feed list, made once by
  `SystemConfigurator.configure()`, and the same bytes of each feed file. Feeds in
  symlinked folders were validated but never loaded; a feed added or edited after
  configuration could be validated but not loaded, or loaded unvalidated.
- The one-writer-per-target rule (`HF-VALIDATION-105`) compares tables as Spark resolves
  them: an omitted or blank catalog is the session's current catalog, and a catalog
  written as the first namespace part counts as the catalog.
- A target `format` of `Delta` or `DELTA` (accepted by validation) no longer fails after
  the data commit with a bare `ValueError` in the partitioning and OPTIMIZE step.
- `partition_columns` are compared with the table's partition columns
  case-insensitively, as Spark resolves column names: `['Region']` for column `region`
  no longer rewrites the whole target on every load.
- Data quality checks read exactly the feed's source or target table (catalog, every
  namespace part, name), the table the load reads. Before, `environment=local` checked
  a same-named table of the current catalog first, a missing table fell back to
  `namespace.name` in another catalog, and multi-part namespaces were cut to their last
  part. A missing table now raises `HF-DATA-QUALITY-010`.
- `custom_check` no longer passes when `sql_query_full_dataset` returns no rows while
  `sql_query_fail_dataset` returns failing rows; such a check fails. When the fail query
  returns more rows than the full query, `passed_rows`, `pass_pct` and `fail_pct` stay
  within their ranges (0 passed, 100% failed).
- A `custom_check` query that fails while it runs (not only while it is analysed) raises
  `HF-DATA-QUALITY-012`; any other Spark error raised while a check runs raises
  `HF-DATA-QUALITY-013` instead of escaping as a raw Spark exception.
- `not_blank_check` treats every Unicode `White_Space` character (tab, newline, CR,
  NO-BREAK SPACE, IDEOGRAPHIC SPACE, ...) as whitespace, not only U+0020.
- `range_check` with `spark_timestamp_format` compares DATE, TIMESTAMP and TIMESTAMP_NTZ
  columns as points in time instead of parsing their text form with the format, which
  failed valid rows.
- `range_check` compares DECIMAL columns with float bounds as exact decimals (not as
  DOUBLE), and reports non-numeric values of a STRING column checked against numeric
  bounds as failing rows instead of aborting with a Spark cast error.
- `DataQualityManager` reads feed files through the configured `StorageProvider`
  instead of the builtin `open()`.
- `DataQualityManager.run()` matches `run_type` case-insensitively and raises
  `HF-DATA-QUALITY-016` for any value other than `PRE_LOAD` or `POST_LOAD`, instead of
  returning no results.
- Log handlers append each record instead of re-reading and rewriting the whole file:
  the I/O per record no longer grows with the log size, and a line another process
  appends to a shared rotating log is no longer overwritten (QA defect C58). New
  `StorageProvider` methods `append()`, `size()` and `is_symlink()` have default
  implementations, so existing providers keep working.
- Each run gets its own logger: two runs with the same `system_name` in one process no
  longer swap log files, and `system_name = root` no longer replaces the host
  application's root handlers (QA defect C11). The run's handlers are still installed on
  `logging.getLogger(system_name)`, but `ConfigurationContext.logging.logger` is no
  longer that same object.
- `depends_on` cycles, a feed depending on itself included, are rejected by validation
  (`HF-VALIDATION-112`, the message shows the cycle) instead of by the load planner after
  the `PRE_LOAD` checks had run; `Orchestrator.run()` returns stage `VALIDATION`. (QA C06)
- `[STAGING_LAYER]` is validated: a blank `format` or namespace part is rejected
  (`HF-VALIDATION-110`) instead of loading. Validation reads `config.ini` as utf-8-sig,
  like `SystemConfigurator`, so a file with a byte order mark is no longer rejected with
  `HF-VALIDATION-007`. CONFIGURATION.md states which `config.ini` problems raise
  `ConfigurationError` from the configurator before validation runs. (QA C07, partly)
- Target namespaces and names that Spark's session catalog cannot create (dot, hyphen,
  space, `!`, non-ASCII) are rejected with `HF-VALIDATION-113` instead of failing after
  the staging schema was created. (QA NEW-validation-2)
- `enforce_schema` `decimal(p,s)` needs `1 <= p <= 38` and `0 <= s <= p`
  (`HF-VALIDATION-055`), and its field names must be unique, ignoring case
  (`HF-VALIDATION-114`); both failed late at load time. (QA NEW-validation-3,
  NEW-validation-4)
- Overlapping runs of one feed (QA C30): every run takes a lease on each target before
  its `PRE_LOAD` checks and holds it until after `POST_LOAD`. A second run waits up to
  `wait_seconds` (default 0) and then fails with `TARGET_LEASE_HELD` (`HF-LOAD-023`),
  having written nothing; a run whose lease expired, was taken over or was broken can no
  longer commit to the target and fails with `TARGET_LEASE_LOST` (`HF-LOAD-024`). Two
  overlapping runs that pinned different source versions can no longer both append, and
  a stalled run can no longer set the target or its `handuflow.sourceVersion` back to an
  older version. The lease lives in the target's own Delta log (change-free
  `UPDATE ... WHERE false` commits); a crashed holder is taken over after
  `duration_seconds` plus `skew_allowance_seconds`. `[LOAD_LEASE] enabled = false`
  restores the earlier behaviour. See "Overlapping runs" in docs/load-types.md for what
  is and is not guaranteed (no multi-table atomicity; external and older writers are not
  fenced; cloud object stores and Unity Catalog are not verified yet).
- Rows committed to a source after the `PRE_LOAD` checks are no longer loaded unchecked
  (QA C18): the run pins one version of each source before `PRE_LOAD`, and the checks
  and the load both read that version; later commits wait for the next run. A
  `custom_check` whose table moves while its SQL runs is retried and then fails with
  `SOURCE_CHANGED_DURING_CHECK` (`HF-DATA-QUALITY-017`); a source recreated, or a
  `custom_selection` that read another version than the checks, fails the load with
  `SOURCE_CHANGED_SINCE_CHECKS` (`HF-LOAD-026`). Nothing is written in either case.
- Two different targets no longer share a staging table. The `<hash>` in the staging
  name `<table_prefix><target namespace>_<hash>__<target name><table_suffix>` now covers
  the catalog, the namespace parts and the table name (16 hex digits), and the readable
  namespace part never contains `__`, so the first `__` always ends the hash. Before,
  crafted names such as `sales.x_<h>__b` and `sales_<h>__x.b` staged in one table and
  one feed's rows were loaded into the other feed's target (QA defect C56). Every
  target gets a new staging table name; staging tables are rewritten on each load, so
  the old ones are only left behind and can be dropped.
- Catalog, namespace and table names are quoted with inner backticks doubled, and the
  staging `table_prefix` and `table_suffix` are quoted as part of one identifier: a
  backtick plus a comment can no longer end the identifier early and make
  `DROP TABLE`, DDL or a `saveAsTable` hit another table. One pair of backticks around a
  name is removed, as documented, so a target written `` `tgt` `` loads into `tgt`
  (QA defect C10).
- A load strategy whose `execute()` does not return a `LoadResult` is a failed feed: the
  wave raises `HF-DISPATCH-002` (with a `TypeError` as cause) and later waves do not
  start. Before, it was logged as a warning and counted as a successful load (QA defect
  C53).
- Feeds of a parallel wave run with the calling thread's Spark local properties
  (scheduler pool, job group, job description) and session tags, like the feed of a
  one-feed wave, so fair-scheduler pools apply and cancelling the job group also cancels
  their Spark jobs (QA defect C54).
- `Orchestrator.run()` raises any unexpected error while data quality checks run as
  `DataQualityError` `HF-DATA-QUALITY-013` with the error as cause, never as a raw
  exception; a `HanduflowError` raised by a check is re-raised unchanged (QA defect
  NEW-failure-4).
- `APPEND_LOAD`, `INCREMENTAL_CDC`, `SCD_TYPE_2`: a change range that Delta cannot read
  with one schema (a column dropped or renamed through column mapping, or an overwrite
  with `overwriteSchema`, after an earlier commit of the range) is read in segments of
  one schema each and aligned onto the schema at `V`, instead of failing every run with
  `CHANGE_FEED_UNAVAILABLE`. A removed column stays in the target, `NULL` for the rows
  loaded after the removal, as documented. (QA C26, NEW-spark_delta-2)
- `INCREMENTAL_CDC`, `SCD_TYPE_2`: a source column renamed, or dropped and added again,
  in the range is refused with `SCHEMA_CHANGE_INCOMPATIBLE` (`HF-LOAD-019`) before
  anything is written, instead of loading the column as `NULL` (or stale) for every key
  the change feed does not show. The error names the recovery
  (`handuflow.nextLoadMode = 'SNAPSHOT_COMPARISON'`). (QA NEW-cdc-1)
- A `TIMESTAMP_NTZ` column added to the source no longer fails every later load with
  Delta's `DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT`: the load enables the target's
  `timestampNtz` table feature right before its data commit. (QA NEW-adversarial-4)
- `APPEND_LOAD` snapshot comparison keeps `EXCEPT ALL`'s row equality but appends the
  snapshot's own rows (`-0.0` stays `-0.0`), and compares `MAP` and `VARIANT` columns by
  the row hash of those columns instead of failing with a raw `AnalysisException`. The
  snapshot at `L` is aligned onto the schema at `V` before `enforce_schema`, so an
  enforce_schema field added with a source column loads.
  (QA C44, NEW-adversarial-6, C43)
- `DUPLICATE_KEY` is raised (not a Python `ValueError`) when the duplicated key holds a
  value Python cannot represent, such as a TIMESTAMP in year 1; the key values are
  reported as strings. A key column named `count` no longer fails with
  `AMBIGUOUS_REFERENCE`. (QA NEW-adversarial-5, C32)
- Internal working columns use reserved `__x_` names, so source columns named like the
  old `__hf_*` working columns load their own values. (QA C31)
- The change feed and the older snapshot of a snapshot comparison are read with Spark's
  `ignoreMissingFiles` / `ignoreCorruptFiles` off, so vacuumed change data is
  `CHANGE_FEED_UNAVAILABLE` instead of silently lost updates. (QA C35)
- A snapshot at `L` with a vacuumed data file, or whose commit log was cleaned up, is
  `CHANGE_FEED_UNAVAILABLE` before anything is written, instead of a raw Spark error or
  `SOURCE_UNREADABLE`. (QA C46)
- A target that is not a Delta table is `TARGET_NOT_MANAGED`, even when it carries
  copied `handuflow.*` properties (it was reported loaded with `target_version` -1).
  (QA NEW-failure-3)
- `FULL_LOAD` reloads a recreated source (its `handuflow.sourceTableId` changed) also
  when its version restarted below `L` (it failed with `SOURCE_VERSION_REGRESSED`), and
  reloads instead of reporting `UNCHANGED` when the source's table id cannot be read.
  `HF-LOAD-010`'s message says which load types it covers. (QA C37)
- An initial `FULL_LOAD` creates the target with its `handuflow.*` properties in the
  data commit, as documented, instead of a separate `SET TBLPROPERTIES` commit. (QA C38)
- Incremental loads read only the source history of their range
  (`DeltaTable.history(n)`), not the whole retained history. (QA C51)

### Security

- `SECURITY.md` states what feed and configuration authors can do (configuration is
  trusted code).
- `log_directory_name` and `log_file_name` that leave the project or the dated log
  folder (`..`, absolute paths, URIs, path separators in the file name) are rejected by
  `SystemConfigurator.configure()` with the new error `HF-CONFIGURATION-005`, before
  anything is written or purged (QA defects NEW-security-1, NEW-security-2, C59).
- The log retention purge no longer follows symbolic links: a linked year, month or day
  folder is skipped, so nothing outside the log tree is deleted and a link no longer
  makes every run fail with `HF-CONFIGURATION-003` (QA defect C59).
  `LocalStorageProvider.delete()` removes a symbolic link itself, never its target.
- `LocalStorageProvider` no longer writes temporary copies to the shared, predictable
  `<tmp>/handuflow`. It uses a private per-process directory made by `tempfile.mkdtemp`
  (mode 0700, current user) and raises the new error `HF-STORAGE-011` if that directory
  is not private any more (QA defect C60).

### Documentation

- README.md says that handu-flow is not affiliated with the owners of the names it uses,
  and CODE_OF_CONDUCT.md names the licence of the text it adapts (CC BY 4.0).
- docs/CONFIGURATION.md and docs/ARCHITECTURE.md say which `config.ini` problems raise
  `ConfigurationError` and which stop the run with stage `VALIDATION` (QA C07).
- docs/TESTING.md describes `scripts/run_full_regression.sh`.
- docs/load-types.md says how to load again after correcting a value `enforce_schema`
  refused.
- docs/load-types.md states the limits that remain, among them the cost of values the change
  feed alters, and what to do when Delta refuses a source version for its age.

## [1.0.1] - 2026-12-22

### Fixed

- `POST_LOAD` data quality checks now run on the feed's target table. In 1.0.0 they ran
  on the source table, so a post-load check never saw the loaded data.

### Added

- Error `HF-DATA-QUALITY-015` for an invalid `target` section in a feed read by the
  data quality manager.

### Documentation

- `docs/CONFIGURATION.md` now says that every feed needs at least one data quality
  check group, and when `PRE_LOAD` and `POST_LOAD` groups run.

### Changed

- GitHub Actions updated: checkout v7, setup-python v7, upload-artifact v7,
  download-artifact v8, codeql-action v4.
- Dependabot version updates removed; the repository keeps only `dev` and `main`.

## [1.0.0] - 2026-12-21

First release under the name `handu-flow` (import package `handuflow`).

### Added

- Load types `APPEND_LOAD`, `INCREMENTAL_CDC` and `SCD_TYPE_2`, driven by the Delta
  Change Data Feed, with re-run safety, schema evolution and handling of source
  restores ([docs/load-types.md](docs/load-types.md)).
- Load results report `source_version`, `target_version` and `load_mode`; targets record
  `handuflow.loadType`, `handuflow.sourceVersion` and `handuflow.sourceTableId`.
- Packaging: `spark`, `test`, `dev` and `docs` extras; `py.typed`; MIT licence metadata.
- Documentation: architecture, configuration, API, error codes, installation,
  development, testing and release process. Governance files and GitHub templates.
- CI/CD: dev checks, release-readiness validation, manual release with PyPI Trusted
  Publishing, security scanning and Dependabot.
- Unit and packaging test suites; opt-in scale tests (`tests/scale`).

### Changed

- Distribution renamed from `handuflow` to `handu-flow`. The import package stays
  `handuflow`, so `from handuflow import Orchestrator` keeps working.
- PySpark and delta-spark moved to the `spark` extra; importing without PySpark now
  explains how to install it.
- `FULL_LOAD` keeps the target's table id and properties when it applies partitioning.
- The orchestrator does not start loads when validation fails, and runs `POST_LOAD`
  checks after the loads.
- Validation, data quality, planning, dispatch and configuration fixes from the
  contract test effort (each covered by tests under `tests/integration`).
- Top-level exports are explicit; `DataFlowError` and the `*Errors` catalogs that were
  reachable through `import *` are now listed in `handuflow.__all__`.

### Removed

- IDE settings (`.idea/`, `.vscode/`) and scratch files from the repository.
  `sandbox/` became `examples/`.
