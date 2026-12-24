# Changelog

All notable changes to handu-flow are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

Releases are cut by `.github/workflows/release.yml`, which requires a
`## [MAJOR.MINOR.PATCH]` section below and uses it as the GitHub Release notes. Before
starting a release, rename `Unreleased` to the version and date.

## [Unreleased]

### Added

- `ValidationError` and its catalog `ValidationErrors` are exported from `handuflow`, as
  `docs/API_REFERENCE.md` already documented.

### Changed

- Importing `handuflow` with PySpark but without delta-spark raises an `ImportError`
  that names delta-spark and the install command, instead of a bare
  `ModuleNotFoundError`.
- Release workflow: the PyPI pre-check fails closed when PyPI cannot be reached, a
  re-run after a partial upload skips files already published, a version must be above
  the latest release tag, and every GitHub Action is pinned to a commit SHA.

### Security

- `SECURITY.md` states what feed and configuration authors can do (configuration is
  trusted code).
### Fixed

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

### Added

- Errors `HF-LOAD-021` `CHANGE_FEED_READ_FAILED` and `HF-LOAD-022` `CONCURRENT_LOAD`
  (both recoverable).
- Target property `handuflow.nextLoadMode`.
### Fixed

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

### Added

- `HF-VALIDATION-106` / `HF-VALIDATION-107`: a source or target catalog, namespace or
  name with a backtick inside it is rejected (a name such as ``tgt` --x`` was read by
  Spark as `tgt` and could write another feed's target).
- `HF-VALIDATION-108`: a feed whose target is its own source table is rejected (a
  `FULL_LOAD` of such a feed replaced its source).
### Fixed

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

### Added

- Error `HF-DATA-QUALITY-016` (`INVALID_RUN_TYPE`).
### Security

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

### Fixed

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

### Fixed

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
