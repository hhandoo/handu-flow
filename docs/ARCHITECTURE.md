# Architecture

handu-flow is a library: it runs inside your Spark driver process and uses the
`SparkSession` you pass in. It has no server, scheduler or database of its own; state
lives in your tables (Delta table properties) and in the project directory (logs).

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
| `dataclasses/` | Shared value types: `Address` (catalog, namespace, name, format) and the staging-layer configuration |

## Run lifecycle

```text
Orchestrator(spark, directory).run()
│
├─ 1. Configure      SystemConfigurator.configure()
│                    config.ini → DefaultConfiguration, StagingLayerConfiguration,
│                    LoggingConfiguration; logger for this run; list of feed YAML files.
│                    A new run_id (UUID4) identifies the run.
│
├─ 2. Validate       ValidationRunner: directory layout, config.ini, feed_meta,
│                    load_details, source/target, feed_specs, data_quality_checks.
│                    Any failure → RunResult(success=False, stage=VALIDATION).
│
├─ 3. Pre-load DQ    DataQualityManager.run("PRE_LOAD") on the sources.
│                    Any failed check → RunResult(success=False, stage=PRE_LOAD_CHECKS).
│
├─ 4. Manifests      LoadManager builds one LoadManifest per feed from its YAML.
├─ 5. Plan           LoadPlanner orders feeds by depends_on into waves
│                    (Kahn's algorithm; cycles are rejected).
├─ 6. Dispatch       LoadDispatcher runs the waves in order; the feeds of one wave run
│                    in a thread pool (one thread per feed) with the caller's Spark
│                    local properties. A failed feed (an exception, a LoadResult with
│                    success=False, or no LoadResult at all) stops the later waves
│                    and raises DataFlowError (HF-DISPATCH-002).
├─ 7. Load           Per feed, the strategy for its load type (below).
│
└─ 8. Post-load DQ   DataQualityManager.run("POST_LOAD") on the targets.
                     Any failed check → RunResult(success=False, stage=POST_LOAD_CHECKS);
                     otherwise RunResult(success=True, stage=COMPLETED). A check that
                     cannot run raises a HanduflowError (unexpected errors:
                     DataQualityError HF-DATA-QUALITY-013, cause attached).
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
- No two feeds may target the same table (enforced by validation for the change-feed
  types).

## Extension points

- **Storage providers:** implement `StorageProvider` (`platform/storage/base.py`). Only
  the local filesystem provider ships today.
- **Load types and checks** are registered in `STRATEGIES` and `CHECK_REGISTRY`; adding
  one also needs a validation rule. There is no plugin loading mechanism.

## Not implemented

System restore points are designed in [restore.md](restore.md) but not built.
