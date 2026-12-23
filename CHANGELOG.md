# Changelog

All notable changes to handu-flow are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

Releases are cut by `.github/workflows/release.yml`, which requires a
`## [MAJOR.MINOR.PATCH]` section below and uses it as the GitHub Release notes. Before
starting a release, rename `Unreleased` to the version and date.

## [Unreleased]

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
