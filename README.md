<p align="center">
  <img src="https://raw.githubusercontent.com/hhandoo/handu-flow/main/docs/assets/android-chrome-192x192.png" width="120" height="120" alt="handu-flow logo">
</p>

# handu-flow

[![CI](https://github.com/hhandoo/handu-flow/actions/workflows/ci-dev.yml/badge.svg?branch=dev)](https://github.com/hhandoo/handu-flow/actions/workflows/ci-dev.yml)
[![Latest release](https://img.shields.io/github/v/release/hhandoo/handu-flow?sort=semver)](https://github.com/hhandoo/handu-flow/releases)
[![PyPI](https://img.shields.io/pypi/v/handu-flow)](https://pypi.org/project/handu-flow/)
[![Python](https://img.shields.io/pypi/pyversions/handu-flow)](https://pypi.org/project/handu-flow/)
[![License: MIT](https://img.shields.io/github/license/hhandoo/handu-flow)](https://github.com/hhandoo/handu-flow/blob/main/LICENSE)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)

**Load Delta Lake tables from YAML, with loads that are safe to re-run.**

handuFLOW is the **F**ramework for **L**akehouse **O**rchestration and **W**orkflows.

You describe each feed in a YAML file: source, target, load type, keys, quality checks and
dependencies. handu-flow validates the whole project, checks the data, works out which
feeds can run in parallel, and loads each target through a staging table in one Delta
commit.

```bash
pip install "handu-flow[spark]"     # local Spark: installs PySpark and Delta Lake
pip install handu-flow              # your platform already provides them
```

```python
from handuflow import Orchestrator

result = Orchestrator(spark, "/path/to/handuflow_dir").run()
print(result.success, result.stage, result.reason)
print(result.report_path)           # an interactive page of what the run did
```

![A load report: every feed as a block, connected to the feeds it reads from](https://raw.githubusercontent.com/hhandoo/handu-flow/main/docs/assets/load-report.png)

It is a library, not a service: it runs inside your Spark driver, has no server and no
telemetry, and needs only PyYAML besides Spark and Delta Lake. The package is called
`handu-flow`; the import is `handuflow`.

**Status: beta.** Tested on local Spark. Databricks, Unity Catalog and cloud object stores
are [not verified yet](#limits-to-know-before-you-adopt-it).

---

## Contents

- [Why handu-flow](#why-handu-flow)
- [What it guarantees](#what-it-guarantees)
- [Limits to know before you adopt it](#limits-to-know-before-you-adopt-it)
- [Features](#features)
- [Architecture](#architecture)
- [Compatibility](#compatibility)
- [Installation](#installation)
- [Quick start](#quick-start)
- [Configuration](#configuration)
- [Load types](#load-types)
- [Data quality checks](#data-quality-checks)
- [Load report](#load-report)
- [Desktop app](#desktop-app)
- [Documentation](#documentation)
- [API overview](#api-overview)
- [Errors and logging](#errors-and-logging)
- [Integration examples](#integration-examples)
- [Testing](#testing)
- [Development](#development)
- [Versioning and releases](#versioning-and-releases)
- [Security](#security)
- [Licence](#licence)
- [Support](#support)

## Why handu-flow

- **Configuration, not code.** One YAML file per feed and one `config.ini` per project.
  Loads, checks and dependencies are declared, so they can be reviewed like any other
  configuration.
- **Validated before anything runs.** The whole project directory is validated first:
  file layout, `config.ini`, every feed's keys, types, addresses, load type and checks. An
  invalid project stops before any data is read or written.
- **Safe incremental loads.** The change-feed load types read Delta Change Data Feed
  ranges, keep track of the last loaded source version on the target, and are safe to
  re-run after an interruption (see [docs/load-types.md](https://github.com/hhandoo/handu-flow/blob/main/docs/load-types.md)).
- **Every run explains itself.** A report shows all feeds as a zoomable diagram, with the
  rows each one changed, its checks, and the reason when something failed.
- **Always through staging.** Every load writes a staging table first and then loads the
  target from it in one commit.

## What it guarantees

| Guarantee | How |
|---|---|
| A target changes in one commit or not at all | Rows go to a staging table first; the target is written by one Delta commit |
| Re-running after a crash neither duplicates nor loses rows | The loaded source version is recorded on the target, and every load type can repeat a range safely |
| Two overlapping runs do not overwrite each other | Each target has a lease, and a run that lost it cannot commit its data ([exact scope](https://github.com/hhandoo/handu-flow/blob/main/docs/load-types.md#overlapping-runs)) |
| The rows checked are the rows loaded | Each Delta source that no feed of the run writes is pinned to one version for the whole run ([limits](https://github.com/hhandoo/handu-flow/blob/main/docs/load-types.md#feeds-that-read-another-feeds-target)) |
| `INCREMENTAL_CDC` equals the source | After a load, the target's business columns hold the source snapshot at that version |
| `SCD_TYPE_2` history is consistent | At most one current row per key, and versions of a key never overlap |
| Failures can be handled in code | Every error is a `HanduflowError` with a stable code ([list](https://github.com/hhandoo/handu-flow/blob/main/docs/ERROR_CODES.md)) |

The full contract, with the conditions for each point, is in
[docs/load-types.md](https://github.com/hhandoo/handu-flow/blob/main/docs/load-types.md).

## Limits to know before you adopt it

- **Not verified on Databricks Runtime, Unity Catalog, Spark Connect or cloud object
  stores.** Concurrency was tested with threads and processes on one machine. Try it on
  your platform with non-critical tables first.
- **No transaction across tables.** Each target commits on its own. If one feed fails,
  targets that already loaded stay loaded.
- **Batch only.** There is no streaming, and SCD Type 2 keeps one version per key per run,
  not one per change.
- **Only handu-flow respects the lease.** Other jobs that write the same target are not
  blocked. On S3 with several drivers, Delta itself needs a log store that supports it.
- **Change-feed loads need Delta sources** with the Change Data Feed enabled.
- **Configuration is trusted.** Feed files can contain SQL that reads anything your Spark
  session can read. Review them like code ([SECURITY.md](https://github.com/hhandoo/handu-flow/blob/main/SECURITY.md)).
- **Restore points reach back about 7 days** with the default `vacuum_hours`, and are not a
  backup: they need the old files of the tables ([details](https://github.com/hhandoo/handu-flow/blob/main/docs/restore.md#how-far-back-you-can-restore)).
- **`APPEND_LOAD` can refuse to guess.** Delta's change feed returns text that is not valid
  UTF-8, and some very old dates, changed. handu-flow takes such rows from the table; where
  that is not certain the load stops with `HF-LOAD-012`
  ([details](https://github.com/hhandoo/handu-flow/blob/main/docs/load-types.md#values-the-change-feed-alters)).

All confirmed defects of the last quality round are fixed
([register](https://github.com/hhandoo/handu-flow/blob/main/artifacts/enterprise-qa/DEFECT_REGISTER.md)).

It is a poor fit if you need streaming, a hosted service with a user interface, or
ingestion from APIs and databases: handu-flow loads from tables Spark can already read.

## Features

Implemented in this release:

| Area | What is there |
|---|---|
| Load types | `FULL_LOAD`, `APPEND_LOAD`, `INCREMENTAL_CDC`, `SCD_TYPE_2` |
| Data quality | `null_check`, `not_blank_check`, `duplicate_check`, `range_check`, `custom_check` (SQL), each as `PRE_LOAD` or `POST_LOAD`, with optional failure thresholds |
| Orchestration | Feed dependencies (`depends_on`) planned into waves; feeds in the same wave load in parallel threads |
| Feed options | Primary or composite keys, partition columns, `OPTIMIZE` with `ZORDER BY`, `VACUUM` retention, schema enforcement (`enforce_schema`), custom SQL selection (`FULL_LOAD` only) |
| Restore | A restore point after each complete run; `restore()` puts all targets back to it together, `undo_restore()` takes that back ([docs/restore.md](https://github.com/hhandoo/handu-flow/blob/main/docs/restore.md)) |
| Metadata | Row-level audit columns (`__x_run_id`, `__x_row_hash`, `__x_source_version`, …) and Delta table properties recording load progress |
| Reporting | An HTML page and a JSON file per run: feed diagram, changed rows, checks, timeline, versions |
| Platform | `config.ini` driven configuration, standard or rotating log files per run, a storage abstraction with a local-filesystem provider |
| Errors | One exception hierarchy (`HanduflowError`) with stable error codes ([docs/ERROR_CODES.md](https://github.com/hhandoo/handu-flow/blob/main/docs/ERROR_CODES.md)) |

## Architecture

```text
Orchestrator.run()
 ├─ SystemConfigurator      read config.ini, set up logging and storage, find feed YAMLs
 ├─ ValidationRunner        validate the directory, config.ini and every feed
 ├─ DataQualityManager      PRE_LOAD checks
 ├─ LoadManager             build load manifests → LoadPlanner (waves) → LoadDispatcher
 │    └─ load strategies    FULL_LOAD | APPEND_LOAD | INCREMENTAL_CDC | SCD_TYPE_2
 │                          source → staging table → target (one commit) → OPTIMIZE / VACUUM
 ├─ DataQualityManager      POST_LOAD checks
 └─ write_report            outbound/<date>/<run id>/load_report.html and .json
```

Details: [docs/ARCHITECTURE.md](https://github.com/hhandoo/handu-flow/blob/main/docs/ARCHITECTURE.md).

## Compatibility

| | Tested in CI | Accepted by the package |
|---|---|---|
| Python | 3.13 | 3.12 or newer |
| Spark (PySpark) | 4.3.0 | 4.1 or newer, below 5 |
| Delta Lake (delta-spark) | 4.5.0 | 4.5 or newer, below 5 |
| Java | 21 | 17 or 21 (needed by Spark) |
| PyYAML | 6.0.5 | 6.x |
| Operating system | Ubuntu | Linux and macOS; on Windows use WSL2 |

Delta Lake decides which Spark versions it works with: delta-spark 4.5.0 needs PySpark
4.1.0 to 4.3.0. pandas is not used or required.

The title of each new [GitHub Release](https://github.com/hhandoo/handu-flow/releases)
names the versions it was tested with, and a constraints file with all exact versions is
attached.

**Cloud platforms:** not supported yet. handu-flow has not been run on Databricks or Microsoft Fabric,
and they ship an older Delta Lake (4.2). Azure Synapse cannot run it: its Spark is too old. What
is known, and notebooks to try: [cloud platforms](https://github.com/hhandoo/handu-flow/blob/main/docs/guides/cloud-platforms.md).

## Performance

Measured on one PC (16 Spark threads, data in memory, one run each); a cluster or cloud
storage will differ. "Next load" has 2 % changed rows.

| Rows | First load | Next load | Nothing new |
|---|---|---|---|
| 1,000 | 15 to 18 s | 11 to 14 s | 3 to 7 s |
| 1,000,000 | 16 to 17 s | 11 to 15 s | 3 to 4 s |
| 10,000,000 | 23 to 29 s | 12 to 20 s | 3 to 4 s |

The ranges cover the four load types. A fixed cost of some seconds per feed dominates small
loads. Details: [performance report](https://github.com/hhandoo/handu-flow/blob/main/artifacts/enterprise-qa/PERFORMANCE_REPORT.md).

## Installation

**From PyPI:**

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install "handu-flow[spark]"
```

On a managed Spark platform that already ships PySpark and Delta Lake, install without
the extra so the platform's own Spark is used: `pip install handu-flow`.

**From Anaconda.org:** not published yet. The conda package is ready to build, and once it is in a
channel, this will install it, with the owner of the channel for `YOUR_USERNAME`:

```bash
conda create -n handu-flow -c YOUR_USERNAME -c conda-forge python=3.13 handu-flow openjdk=21
conda activate handu-flow
pip install "handu-flow[spark]"     # PySpark and Delta Lake; not on a managed platform
```

In an existing environment: `conda install -c YOUR_USERNAME handu-flow`. No conda channel has a
delta-spark that fits, so Spark comes from PyPI:
[docs/CONDA_PACKAGING.md](https://github.com/hhandoo/handu-flow/blob/main/docs/CONDA_PACKAGING.md).

**For development:** `pip install -e ".[dev]"` in a clone, see
[docs/DEVELOPMENT.md](https://github.com/hhandoo/handu-flow/blob/main/docs/DEVELOPMENT.md).

More options (extras, from source, from a wheel): [docs/INSTALLATION.md](https://github.com/hhandoo/handu-flow/blob/main/docs/INSTALLATION.md).

## Quick start

A handu-flow project is a directory:

```text
handuflow_dir/
├── config.ini
└── feed_configuration/
    └── customers/
        └── customers.yml
```

`config.ini`:

```ini
[DEFAULT]
system_name=CustomerHub
environment=dev

[STAGING_LAYER]
catalog=spark_catalog
namespace_comma_separated=staging
table_prefix=t_stg__
table_suffix=__s
format=delta

[LOGGING]
type=standard
log_directory_name=logs
log_file_name=hf_log
default_log_level=20
```

`feed_configuration/customers/customers.yml`:

```yaml
feed_meta:
  unique_identifier: "customers"
  vacuum_hours: 168

load_details:
  type: "SCD_TYPE_2"

source:
  catalog:
  namespace: ["raw"]
  name: "customers"
  format: "delta"

target:
  catalog:
  namespace: ["curated"]
  name: "customers_history"
  format: "delta"

feed_specs:
  primary_key: "customer_id"

data_quality_checks:
  - check_group_identifier: "customers_ids"
    description: "customer ids are present and unique"
    run_type: "PRE_LOAD"
    column: "customer_id"
    checks:
      - name: "null_check"
      - name: "duplicate_check"
```

Run it:

```python
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from handuflow import Orchestrator

builder = (
    SparkSession.builder.master("local[*]")
    .enableHiveSupport()
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()

result = Orchestrator(spark, "handuflow_dir").run()
if not result.success:
    raise SystemExit(f"{result.stage}: {result.reason}")
```

The change-feed load types need the Delta Change Data Feed on the source table:
`ALTER TABLE raw.customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true)`.

A runnable example with three dependent feeds is in [examples/](https://github.com/hhandoo/handu-flow/blob/main/examples/run_example.py). The
[user guide](https://github.com/hhandoo/handu-flow/blob/main/docs/USER_GUIDE.md) continues from here: load types, checks, scheduling, and what
to do when a run stops.

## Configuration

- `config.ini`: `[DEFAULT]` (system name, environment), `[STAGING_LAYER]` (where staging
  tables go) and `[LOGGING]` (log type, location, level, rotation, retention). Optional:
  `[LOAD_LEASE]` (overlapping runs), `[ORCHESTRATION]` (parallel loads) and `[OUTBOUND]`
  (the load report).
- One YAML file per feed under `feed_configuration/`: `feed_meta`, `load_details`,
  `source`, `target`, `feed_specs` and `data_quality_checks`.

Every key, its type and its validation rule: [docs/CONFIGURATION.md](https://github.com/hhandoo/handu-flow/blob/main/docs/CONFIGURATION.md).

## Load types

| Load type | Reads | Writes the target by |
|---|---|---|
| `FULL_LOAD` | the whole source (or a custom SQL selection) | overwriting it |
| `APPEND_LOAD` | rows inserted since the last load (Change Data Feed) | appending them |
| `INCREMENTAL_CDC` | changes since the last load, reduced to one per key | one `MERGE` (insert, update, delete) |
| `SCD_TYPE_2` | changes since the last load, reduced to one per key | one `MERGE` that closes old versions and opens new ones |

The full contract, including keys, re-runs, schema changes and source restores:
[docs/load-types.md](https://github.com/hhandoo/handu-flow/blob/main/docs/load-types.md).

## Data quality checks

| Check | Fails a row when | Parameters |
|---|---|---|
| `null_check` | the column is NULL | `threshold` (optional) |
| `not_blank_check` | the column is empty or only whitespace (NULLs are left to `null_check`) | `threshold` (optional) |
| `duplicate_check` | the column's value occurs more than once (every such row counts; NULLs do not) | `threshold` (optional) |
| `range_check` | the value is outside `[from_inc, to_exc)` | `range`, `threshold` (optional) |
| `custom_check` | your SQL returns it | `sql_query_full_dataset`, `sql_query_fail_dataset`, `threshold` (optional) |

`threshold` is the fraction of failing rows tolerated (for example `0.1` = 10%); without
one, any failing row fails the check. A failed `PRE_LOAD` check stops the run before any
load. A failed `POST_LOAD` check fails the run after the loads.

## Load report

Each run writes `outbound/<date>/<run id>/load_report.html` to the project folder. It is one
file that works offline in any browser:

- a diagram of all feeds that you can zoom, drag and search, also with hundreds of feeds;
- for each feed its source, target, keys, checks before and after the load, rows inserted,
  updated and deleted, versions, duration and error;
- sortable tables, a timeline, and the versions of Spark, Delta Lake, Python and Java in the
  run beside the supported ones.

`load_report.json` holds the same facts for your own tools. The report is written after the
loads and can never fail or change a run. Settings and details:
[docs/RUN_REPORT.md](https://github.com/hhandoo/handu-flow/blob/main/docs/RUN_REPORT.md).

## Desktop app

[configurator/](https://github.com/hhandoo/handu-flow/blob/main/configurator/README.md) is an app for Windows,
macOS and Linux that guides you through `config.ini` and the feed files and checks them with
handu-flow's own rules, without Spark or Java. It exports the configuration as a zip, and Claude
Code or another AI application can connect to it (MCP) to read, check and change the
configuration. The app is built separately and is not part of the Python package. Download it from
the [releases](https://github.com/hhandoo/handu-flow/releases), 1.2.0 or newer.

## Documentation

| Read | For |
|---|---|
| [Examples](https://github.com/hhandoo/handu-flow/blob/main/examples/README.md) | Small programs to run on your computer, and cloud notebooks |
| [Tutorial](https://github.com/hhandoo/handu-flow/blob/main/docs/guides/tutorial.md) | A first project, step by step |
| Guides | [SCD Type 2](https://github.com/hhandoo/handu-flow/blob/main/docs/guides/scd-type-2-delta-lake.md), [incremental loads](https://github.com/hhandoo/handu-flow/blob/main/docs/guides/incremental-load-change-data-feed.md), [append-only loads](https://github.com/hhandoo/handu-flow/blob/main/docs/guides/append-only-load.md), [data quality checks](https://github.com/hhandoo/handu-flow/blob/main/docs/guides/data-quality-checks.md), [scheduling and CI](https://github.com/hhandoo/handu-flow/blob/main/docs/guides/scheduling-and-ci.md), [operations](https://github.com/hhandoo/handu-flow/blob/main/docs/guides/operations.md), [feed recipes](https://github.com/hhandoo/handu-flow/blob/main/docs/guides/feed-recipes.md) |
| [FAQ](https://github.com/hhandoo/handu-flow/blob/main/docs/FAQ.md), [Glossary](https://github.com/hhandoo/handu-flow/blob/main/docs/GLOSSARY.md) | Short answers and terms |
| [User guide](https://github.com/hhandoo/handu-flow/blob/main/docs/USER_GUIDE.md) | The whole way from installing to production |
| [Configuration](https://github.com/hhandoo/handu-flow/blob/main/docs/CONFIGURATION.md) | Every key of `config.ini` and the feed files |
| [Load types](https://github.com/hhandoo/handu-flow/blob/main/docs/load-types.md) | What each load type guarantees, and recovery |
| [System restore](https://github.com/hhandoo/handu-flow/blob/main/docs/restore.md) | Putting all targets back to an earlier run, and undoing it |
| [Load report](https://github.com/hhandoo/handu-flow/blob/main/docs/RUN_REPORT.md) | The page and the JSON file each run writes |
| [Error codes](https://github.com/hhandoo/handu-flow/blob/main/docs/ERROR_CODES.md) | Every `HF-*` code |
| [API reference](https://github.com/hhandoo/handu-flow/blob/main/docs/API_REFERENCE.md) | Public classes and functions |
| [Architecture](https://github.com/hhandoo/handu-flow/blob/main/docs/ARCHITECTURE.md) | How a run works inside |
| [Installation](https://github.com/hhandoo/handu-flow/blob/main/docs/INSTALLATION.md), [Development](https://github.com/hhandoo/handu-flow/blob/main/docs/DEVELOPMENT.md), [Testing](https://github.com/hhandoo/handu-flow/blob/main/docs/TESTING.md), [Releases](https://github.com/hhandoo/handu-flow/blob/main/docs/RELEASE_PROCESS.md) | Setting up, contributing, publishing |

## API overview

| Name | Purpose |
|---|---|
| `Orchestrator(spark, directory).run() -> RunResult` | Run the whole lifecycle |
| `RunResult` | Outcome: `run_id`, `success`, `stage` (a `RunStage`), `reason`, `error_code`, `report_path`, `restore_point_id` |
| `Orchestrator.restore(restore_point_id)`, `undo_restore()`, `release_restore_hold()` | Put all targets back to the state after an earlier run |
| `SystemConfigurator(directory, spark)` | Read `config.ini` and build a `ConfigurationContext` |
| `ValidationRunner(context).run()` | Validate a project without loading anything |
| `DataQualityManager(context).run("PRE_LOAD")` | Run one phase of the data quality checks |
| `HanduflowError` and subclasses | Errors with `code`, `message` and context |

Full reference: [docs/API_REFERENCE.md](https://github.com/hhandoo/handu-flow/blob/main/docs/API_REFERENCE.md).

## Errors and logging

- `run()` returns `success=False` with the stage and reason when validation or a data
  quality check fails, when another run holds a target, or when a restore put runs on hold. A load failure is logged and raised (`DataFlowError`, code
  `HF-DISPATCH-002`, with the original error chained).
- All handu-flow errors are `HanduflowError` subclasses with a stable `code`
  ([docs/ERROR_CODES.md](https://github.com/hhandoo/handu-flow/blob/main/docs/ERROR_CODES.md)).
- Each run logs to `<directory>/<log_directory_name>/YYYY/MM/DD/<log_file_name>_<run_id>.log`
  (with `type = rotating`, all runs log to `<log_directory_name>/<log_file_name>.log`) through Python `logging`, with the logger named after `system_name`.

## Integration examples

**Validate configuration in CI without loading data**

```python
from handuflow import SystemConfigurator, ValidationRunner

configurator = SystemConfigurator("handuflow_dir", spark)
configurator.configure()
results = ValidationRunner(configurator.get_configuration_context()).run()
failed = [r for r in results if not r.passed]
```

**Schedule a run (Airflow, cron, Databricks job)**: call `Orchestrator(...).run()` in the
task and fail the task when `success` is false, as in the quick start.

## Testing

Loads are tested on real Spark and Delta tables. The QA suite compares target contents
with an expected result calculated separately from handu-flow's own code, and also covers
crashes between commits, overlapping runs, schema changes and hostile input.

Pull requests into `main` must pass formatting, linting, type checking, `bandit`, the
unit and integration tests, and an install of the built package in a clean environment.
Dependencies are audited with `pip-audit` and the code is scanned with CodeQL. The
adversarial suite in `tests/qa` takes longer and is run by hand, not in CI.

```bash
pip install -e ".[dev]"
pytest tests/unit                   # fast, no Spark session
pytest tests/integration            # Spark + Delta on small local tables
pytest tests/qa                     # adversarial, failure and concurrency tests (slow)
```

Details, including the opt-in scale tests: [docs/TESTING.md](https://github.com/hhandoo/handu-flow/blob/main/docs/TESTING.md).

## Development

See [docs/DEVELOPMENT.md](https://github.com/hhandoo/handu-flow/blob/main/docs/DEVELOPMENT.md) and [CONTRIBUTING.md](https://github.com/hhandoo/handu-flow/blob/main/CONTRIBUTING.md).
Development happens on `dev`; `main` holds released code.

## Versioning and releases

handu-flow follows [Semantic Versioning](https://semver.org/). The version comes from the
Git tag (`vMAJOR.MINOR.PATCH`). Releases are started by hand and published to PyPI with
Trusted Publishing; see [docs/RELEASE_PROCESS.md](https://github.com/hhandoo/handu-flow/blob/main/docs/RELEASE_PROCESS.md) and
[CHANGELOG.md](https://github.com/hhandoo/handu-flow/blob/main/CHANGELOG.md).

## Security

Please report vulnerabilities privately as described in [SECURITY.md](https://github.com/hhandoo/handu-flow/blob/main/SECURITY.md).

## Licence

MIT. See [LICENSE](https://github.com/hhandoo/handu-flow/blob/main/LICENSE).

handu-flow is an independent project. It is not affiliated with, sponsored by or endorsed
by the Apache Software Foundation, the Delta Lake project, the Linux Foundation or
Databricks. Apache, Apache Spark and Spark are trademarks of the Apache Software
Foundation; Delta Lake, Databricks and other names are trademarks of their owners. They
are used here only to say what handu-flow works with. PySpark and Delta Lake are not part
of this package; they are installed separately under their own licence (Apache-2.0).

## Support

Bugs and feature requests: [GitHub issues](https://github.com/hhandoo/handu-flow/issues).
