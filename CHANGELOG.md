# Changelog

All notable changes to handu-flow are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

Releases are cut by `.github/workflows/release.yml`, which requires a
`## [MAJOR.MINOR.PATCH]` section below and uses it as the GitHub Release notes. Before
starting a release, rename `Unreleased` to the version and date.

## [Unreleased]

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
