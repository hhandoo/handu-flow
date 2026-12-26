---
title: "Architecture: how a handu-flow run works"
description: "How handu-flow runs inside the Spark driver: validation, checks, waves of parallel feeds, staging tables, leases and restore points."
---

# Architecture

handu-flow is a library: it runs inside your Spark driver process and uses the
`SparkSession` you pass in. It has no server, scheduler or database of its own; state
lives in your tables (Delta table properties) and in the project directory (logs and
reports).

## Package layout

| Package (`src/handuflow/…`) | Responsibility |
|---|---|
| `orchestrator/` | `Orchestrator.run()` and `RunResult`: the end-to-end lifecycle |
| `platform/configurator/` | `SystemConfigurator`: reads `config.ini`, sets up storage and logging, lists feed files, builds the `ConfigurationContext` |
| `platform/validation/` | `ValidationRunner` and one validation class per rule set (`validations/`) |
| `platform/storage/` | Storage abstraction (`StorageManager`, `StoragePath`, `StorageProvider`) with a local-filesystem provider |
| `platform/logging/` | Log handlers that write through the storage layer (standard and rotating) |
| `platform/exceptions/` | `HanduflowError`, domain subclasses and the error-code catalogs |
| `data_quality/` | `DataQualityManager` and the five check implementations |
| `data_flow_manager/` | Load manifests, planning, dispatch and the load strategies |
| `restore/` | Restore points, `restore()`, `undo_restore()` and the hold on runs ([restore.md](restore.md)) |
| `reporting/` | `RunRecorder` and `write_report`: the load report each run writes ([RUN_REPORT.md](RUN_REPORT.md)) |
| `dataclasses/` | Shared value types: `Address` (catalog, namespace, name, format) and the staging-layer configuration |

## Run lifecycle

```text
Orchestrator(spark, directory).run()
│
├─ 1. Configure      SystemConfigurator.configure()
│                    config.ini → DefaultConfiguration, StagingLayerConfiguration,
│                    LoggingConfiguration; logger for this run; list of feed YAML files.
│                    A new run_id (UUID4) identifies the run.
│                    A config.ini that cannot be read or used → ConfigurationError
│                    (HF-CONFIGURATION-*) is raised; there is no RunResult.
│
├─ 2. Validate       ValidationRunner: directory layout, config.ini, feed_meta,
│                    load_details, source/target, feed_specs, data_quality_checks,
│                    depends_on (unknown ids and cycles).
│                    Any failure of a validation → RunResult(success=False, stage=VALIDATION).
│
├─ 3. Lease          RunLeases over every feed's target (skipped with [LOAD_LEASE]
│                    enabled = false): acquire all, in sorted order, waiting up to
│                    the largest feed_meta.lease_wait_seconds (else wait_seconds).
│                    A target that does not exist yet is deferred: its creating
│                    commit is the acquire. A lease held by another run →
│                    the run stops with HF-LOAD-023, nothing is loaded.
│                    The heartbeat runs from the first acquire on (renews every
│                    duration / 3, up to 8 leases at once, on the
│                    driver alone: driver_commit.py).
│                    A restore hold is checked next: RunResult(success=False,
│                    stage=RESTORE_HOLD, HF-RESTORE-001), nothing is loaded.
├─ 4. Snapshot       resolve_run_snapshot pins one version V per source
│                    (ConfigurationContext.run_snapshot, run_leases). Sources that
│                    are not Delta, and such tables in custom SQL, are refreshed,
│                    so that new files are seen (custom checks: in step 5).
│
├─ 5. Pre-load DQ    DataQualityManager.run("PRE_LOAD") on the sources at V
│                    (custom_check: version sandwich, re-pin and retry ≤ 3, then
│                    HF-DATA-QUALITY-017).
│                    Any failed check → RunResult(success=False, stage=PRE_LOAD_CHECKS).
│
├─ 6. Manifests      LoadManager builds one LoadManifest per feed from its YAML.
├─ 7. Plan           LoadPlanner orders feeds by depends_on into waves
│                    (Kahn's algorithm). Validation has already rejected cycles;
│                    the planner rejects them again when used on its own.
├─ 8. Dispatch       LoadDispatcher runs the waves in order; the feeds of one wave run
│                    in a thread pool ([ORCHESTRATION] max_parallel_feeds) with the caller's Spark
│                    local properties. A failed feed (an exception, a LoadResult with
│                    success=False, or no LoadResult at all) stops the later waves
│                    and raises DataFlowError (HF-DISPATCH-002).
├─ 9. Load           Per feed, the strategy for its load type (below), reading the
│                    source at V; every target data commit carries the lease token.
│
├─ 10. Post-load DQ  DataQualityManager.run("POST_LOAD") on the targets at the
│                    versions the loads committed.
│                    Any failed check → RunResult(success=False, stage=POST_LOAD_CHECKS);
│                    otherwise RunResult(success=True, stage=COMPLETED). A check that
│                    cannot run raises a HanduflowError (unexpected errors:
│                    DataQualityError HF-DATA-QUALITY-013, cause attached).
│
├─ finally           Stop the heartbeat, release every lease (reverse order), on every
│                    exit path; a failed release is a note on the original error.
│
└─ Report            write_report: outbound/<date>/<run id>/load_report.html and .json,
                     also after a failure (off with [OUTBOUND] enabled = false). A
                     problem here is a warning in the log and changes nothing else.
```

## Load strategies

`data_flow_manager/load_strategy/` holds one class per load type, registered in
`STRATEGIES`. Every strategy follows the same sequence:

1. Read the source (whole snapshot, or a Change Data Feed range for the incremental
   types).
2. Write the change set to the feed's **staging table**.
3. Load the target from staging in **one commit** (overwrite, append or `MERGE`).
4. Record progress as Delta table properties on the target (`handuflow.loadType`,
   `handuflow.sourceVersion`, `handuflow.sourceTableId`).
5. Apply partitioning, run `OPTIMIZE` (if configured) and `VACUUM`.
6. Return a `LoadResult` with row counts, versions and the load mode.

`FullLoadStrategy` and `IncrementalLoadStrategy` (base of `AppendLoadStrategy`,
`IncrementalCDCStrategy` and `SCDType2Strategy`) share helpers in `base.py`. The
behaviour each type guarantees is specified in [load-types.md](load-types.md).

## Concurrency and consistency

- Feeds in the same wave share one `SparkSession` and run in parallel threads. Each
  thread starts with the calling thread's Spark local properties (scheduler pool, job
  group, job description) and session tags, through `pyspark.inheritable_thread_target`,
  so fair-scheduler pools and job-group cancellation apply to every feed.
- Each target has its own staging table: the name's hash covers the target's catalog,
  namespace and name, and the readable part before it never contains `__`, so two
  different targets cannot map to the same staging name.
- Every identifier part is back-quoted with inner backticks doubled; one pair of
  backticks around a configured name is removed first (`Address`,
  `StagingLayerConfiguration`).
- Each feed's target is written in a single Delta commit, so a target is never left
  half-written. There is **no** atomicity across tables: if a wave fails, feeds that
  already committed stay committed.
- Incremental loads are safe to re-run: progress is recorded after the data commit, and
  a repeated range does not duplicate or lose rows ([load-types.md](load-types.md#re-runs)).
- No two feeds may target the same table (enforced by validation for every load type).
- Overlapping runs of a project are serialised per target by a lease stored in the
  target's own Delta log; a stale run's data commits are fenced by Delta's idempotent
  transaction ids. Each run loads the source versions its `PRE_LOAD` checks read.
  Neither gives atomicity across tables, and writers outside handu-flow are not fenced
  ([load-types.md](load-types.md#overlapping-runs)).

## Load report

`RunRecorder` notes facts while the run goes on: stage times, validation results, the run
snapshot, the check managers and the load results. Everything that could fail, such as reading
the feed files again or asking Spark for its version, happens in `write_report`, after the
leases are released and inside one error handler.

The page embeds the facts as JSON with every `<` escaped, and its script only sets text, so a
table name or an error message cannot become markup. A content security policy allows the
page's own style and script by their hashes and no network request. The versions it calls
supported are in `reporting/compatibility.py`; a test keeps them equal to `pyproject.toml` and
the README.

## Extension points

- **Storage providers:** implement `StorageProvider` (`platform/storage/base.py`). Only
  the local filesystem provider ships today. Pass yours as
  `Orchestrator(..., storage_provider=...)`, or to
  `SystemConfigurator.set_storage_provider()` when you use the parts yourself.
- **Load types and checks** are registered in `STRATEGIES` and `CHECK_REGISTRY`; adding
  one also needs a validation rule. There is no plugin loading mechanism.

## Restore points

`restore/` records the state of every target at the end of a run and puts them all back to it
([restore.md](restore.md)). It uses the leases of the runs, so there is no second lock:

- `manager.py`: the order of a restore, its rollback, the undo and the hold on runs;
- `table_state.py`: the state of one table, and Delta's `RESTORE` with its checks;
- `store.py`: the two metadata tables in the staging schema.

`Orchestrator.run()` asks for a hold right after it took the leases (stage `RESTORE_HOLD`) and
records the restore point right before it releases them.
