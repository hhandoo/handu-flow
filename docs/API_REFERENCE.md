---
title: "Python API reference"
description: "The public Python API of handu-flow: Orchestrator, RunResult, validation, data quality checks, target leases, storage and errors."
---

# API reference

The import package is `handuflow`. Everything listed under **Public API** is exported
from the top level (`from handuflow import …`) and follows semantic versioning.
Modules not re-exported there are internal and may change in a minor release.

## Public API

### Orchestrator

```python
Orchestrator(spark_session: SparkSession, handu_flow_directory_path: str, *,
             storage_provider: StorageProvider | None = None)
Orchestrator.run() -> RunResult

# System restore (restore.md)
Orchestrator.list_restore_points() -> list[RestorePoint]                  # newest first
Orchestrator.validate_restore_point(restore_point_id) -> RestoreCheck     # changes nothing
Orchestrator.restore(restore_point_id, *, initiated_by=None) -> RestoreResult
Orchestrator.undo_restore(*, initiated_by=None) -> RestoreResult
Orchestrator.release_restore_hold(*, released_by=None, force=False) -> bool
Orchestrator.restore_history() -> list[RestoreEvent]                      # oldest first
```

Runs the full lifecycle on a project directory ([ARCHITECTURE.md](ARCHITECTURE.md)).
A failed validation, a failed data quality check, a target lease held by another run and a restore
hold are returned as `RunResult(success=False, …)`. A
load failure is logged and raised as `DataFlowError` (`HF-DISPATCH-002`) with the
failing feed's exception as `__cause__`; a strategy that does not return a `LoadResult`
is a failed feed (cause: `TypeError`). A data quality check that cannot run is not a
failed check: it raises a `HanduflowError`, and any unexpected error (for example a
Spark task failure) is raised as `DataQualityError` (`HF-DATA-QUALITY-013`) with that
error as `__cause__`. Loads committed before a post-load check are not undone.

`Orchestrator.report_path` is where the last run wrote its [load report](RUN_REPORT.md). Use it
when `run()` raised and there is no `RunResult`. `Orchestrator.run_id` is the id of the last run.

### RunResult, RunStage

```python
@dataclass(frozen=True)
class RunResult:
    run_id: str | None      # UUID4 of the run
    success: bool
    stage: RunStage         # where the run stopped
    reason: str | None = None
    error_code: str | None = None  # first failed rule, HF-LOAD-023 (held lease) or
                                   # HF-RESTORE-001 (hold); None for failed checks
    report_path: str | None = None  # the run's load report (HTML); None when off or not written
    restore_point_id: str | None = None  # None when the run recorded no restore point

class RunStage(StrEnum):
    VALIDATION, LOAD_LEASE, RESTORE_HOLD, PRE_LOAD_CHECKS, POST_LOAD_CHECKS, COMPLETED
    # LOAD_LEASE: another run holds a target's lease (HF-LOAD-023); nothing was loaded
    # RESTORE_HOLD: runs are on hold after a restore (HF-RESTORE-001); nothing was loaded
```

### RestorePoint, RestoreCheck, RestoreResult, RestoreEvent

Frozen dataclasses; [restore.md](restore.md) explains the values.

| Class | Fields |
|---|---|
| `RestorePoint` | `restore_point_id`, `created_at`, `run_id`, `failed_checks`, `feeds` |
| `RestorePointFeed` | `feed_id`, `load_type`, `target`, `state`, `version` |
| `RestoreCheck` | `restore_point_id`, `restorable`, `problems`, `already_restored`, `warnings` |
| `RestoreResult` | `execution_id`, `restore_point_id`, `status` (`COMPLETED`, `NO_OP`, `UNDONE`), `runs_held`, `tables`, `feeds_not_covered`, `warnings` |
| `RestoredTable` | `feed_id`, `target`, `status` (`RESTORED`, `UNCHANGED`, `SKIPPED`, `PENDING`, `FAILED`), `state`, `previous`, `error` |
| `RestoreEvent` | `sequence`, `event_time`, `event`, `execution_id`, `restore_point_id`, `runs_held`, `held_before`, `initiated_by`, `message`, `tables`, `unfinished` |

### SystemConfigurator, ConfigurationContext

```python
configurator = SystemConfigurator(handu_flow_directory_path: str, spark: SparkSession)
configurator.configure()                       # reads config.ini, sets up logging
context = configurator.get_configuration_context()
configurator.run_id                            # the run's UUID4
```

`ConfigurationContext` bundles the run id, storage path, default, staging, logging and
Spark configuration and the list of feed YAML files. A missing or invalid `config.ini`
raises `ConfigurationError`.

### ValidationRunner, Validation, ValidationResult

```python
runner = ValidationRunner(context)
results: list[ValidationResult] = runner.run(raise_on_failure=False)
runner.all_passed()  # True when every validation passed

@dataclass
class ValidationResult:
    validation_key: int
    validation_name: str
    passed: bool
    message: str = ""
    error_code: str | None = None  # HF-VALIDATION-* when it failed
```

`Validation` is the base class of the rule sets. With `raise_on_failure=True` a
single failure is raised as its own `ValidationError`. Several are raised as one
`ValidationError` `HF-VALIDATION-001`, with each of them in `error.context["failures"]`.

### lease_status, break_target_lease

```python
lease_status(spark, table_identifier: str, *, history_window: int = 50) -> dict[str, Any]
break_target_lease(spark, table_identifier: str, reason: str, *,
                   history_window: int = 50, logger: logging.Logger | None = None) -> int
```

For operators ([Overlapping runs](load-types.md#overlapping-runs)). `lease_status` only reads. It
always returns `target`, `exists` and `held`, for an existing Delta target also `epoch`, and once
a run has held the lease `op`, `run_id`, `system_name`, `feeds`, `host`, `pid`, `acquired_at`,
`version`, `age_seconds`, `duration_seconds` and `expires_in_seconds` (negative once expired).

`break_target_lease` takes the lease from its holder and returns the new epoch. The holder's next
commit fails with `HF-LOAD-024`. An empty reason raises `ValueError`; a target that does not exist
or cannot hold a lease raises `DataFlowError` `HF-LOAD-025`.

### DataQualityManager

```python
DataQualityManager(context).run(run_type: str = "PRE_LOAD") -> list[CheckResult]
```

Runs every check group of the given `run_type` (`PRE_LOAD` or `POST_LOAD`) and returns
one result per check, with the counts, the feed (`feed_identifier`) and whether it passed. The class
`CheckResult` is not exported from `handuflow`. `run_type` is matched
case-insensitively, ignoring surrounding whitespace; any other value raises
`DataQualityError` `HF-DATA-QUALITY-016`. Feed files are read through the configured
`StorageProvider`.

### Storage

`StorageManager`, `StoragePath` and `StorageProvider` give file access independent of
the backing store. `StorageFileHandler` and `StorageRotatingFileHandler` are
`logging.Handler`s that write through it, one `StorageProvider.append()` per record.
`append()`, `size()` and `is_symlink()` have default implementations (read and rewrite
through `write_safe()`, read the file, `False`); providers that can do better override
them, as `LocalStorageProvider` does.

### Errors

```python
class HanduflowError(Exception):
    code: str            # e.g. "HF-LOAD-004"
    message: str
    recoverable: bool
    context: dict        # keyword context given when raised
    cause: Exception | None
    def to_dict(self) -> dict: ...
```

| Class | Raised for |
|---|---|
| `ConfigurationError` | `config.ini` and directory problems (`ConfigurationErrors`) |
| `StorageError` | the private temporary directory cannot be used (`HF-STORAGE-011`, `StorageErrors.UNSAFE_TEMP_DIRECTORY`); the local provider raises plain `OSError` for file access problems |
| `DataQualityError` | check configuration problems (`DataQualityErrors`) |
| `DataFlowError` | manifests, planning, dispatch and load failures (`ManifestErrors`, `PlanningErrors`, `DispatchErrors`, `LoadErrors`) |
| `RestoreError` | a `DataFlowError`: restore points, restores and the hold on runs (`RestoreErrors`) |
| `ValidationError` | validation with `raise_on_failure=True` (`ValidationErrors`) |

All codes: [ERROR_CODES.md](ERROR_CODES.md).

```python
from handuflow import HanduflowError, Orchestrator

try:
    result = Orchestrator(spark, "handuflow_dir").run()
except HanduflowError as error:
    log.error("handu-flow failed: %s", error.to_dict())
    raise
```

### Version

`handuflow.__version__` is the installed version string.

## Lower-level API (advanced)

These are importable from their modules and used by the orchestrator. They are stable
enough to use, but not part of the top-level export list.

| Name | Module | Use |
|---|---|---|
| `STRATEGIES` | `handuflow.data_flow_manager.load_strategy` | load type → strategy class |
| `FullLoadStrategy`, `AppendLoadStrategy`, `IncrementalCDCStrategy`, `SCDType2Strategy` | same | `Strategy(load_manifest, context).execute() -> LoadResult` loads one feed |
| `LoadManager` | `handuflow.data_flow_manager.load_manager` | `dispatch_load() -> PlanResult` for all feeds |
| `LoadResult` | `handuflow.data_flow_manager.dataclass.load_result` | counts (`records_read`, `records_inserted`, `records_updated`, `records_deleted`, `records_written`), `source_version`, `target_version`, `load_mode` |
