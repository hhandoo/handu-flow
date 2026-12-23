# Changelog

All notable changes to handu-flow are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

Releases are cut by `.github/workflows/release.yml`, which requires a
`## [MAJOR.MINOR.PATCH]` section below and uses it as the GitHub Release notes. Before
starting a release, rename `Unreleased` to the version and date.

## [Unreleased]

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
