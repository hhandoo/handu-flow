# handu-flow

[![CI](https://github.com/hhandoo/handu-flow/actions/workflows/ci-dev.yml/badge.svg?branch=dev)](https://github.com/hhandoo/handu-flow/actions/workflows/ci-dev.yml)
[![Latest release](https://img.shields.io/github/v/release/hhandoo/handu-flow?sort=semver)](https://github.com/hhandoo/handu-flow/releases)
[![PyPI](https://img.shields.io/pypi/v/handu-flow)](https://pypi.org/project/handu-flow/)
[![Python](https://img.shields.io/pypi/pyversions/handu-flow)](https://pypi.org/project/handu-flow/)
[![License: MIT](https://img.shields.io/github/license/hhandoo/handu-flow)](LICENSE)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)

**handu-flow** is a configuration-driven framework for loading data between Spark tables,
with first-class support for Delta Lake. You describe each feed (source, target, load
type, keys, data quality checks and dependencies) in a YAML file; handu-flow validates
the whole project, runs the data quality checks, works out which feeds can load in
parallel and loads them through a staging layer.

```bash
pip install "handu-flow[spark]"     # local Spark: installs PySpark and Delta Lake
pip install handu-flow              # managed Spark runtimes that already provide them
```

```python
from handuflow import Orchestrator

result = Orchestrator(spark, "/path/to/handuflow_dir").run()
print(result.success, result.stage, result.reason)
```

> The distribution is called `handu-flow`; the Python import package is `handuflow`.

---

## Contents

- [Why handu-flow](#why-handu-flow)
- [Features](#features)
- [Architecture](#architecture)
- [Supported platforms](#supported-platforms)
- [Installation](#installation)
- [Quick start](#quick-start)
- [Configuration](#configuration)
- [Load types](#load-types)
- [Data quality checks](#data-quality-checks)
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
  re-run after an interruption (see [docs/load-types.md](docs/load-types.md)).
- **Always through staging.** Every load writes a staging table first and then loads the
  target from it in one commit.

## Features

Implemented in this release:

| Area | What is there |
|---|---|
| Load types | `FULL_LOAD`, `APPEND_LOAD`, `INCREMENTAL_CDC`, `SCD_TYPE_2` |
| Data quality | `null_check`, `not_blank_check`, `duplicate_check`, `range_check`, `custom_check` (SQL), each as `PRE_LOAD` or `POST_LOAD`, with optional failure thresholds |
| Orchestration | Feed dependencies (`depends_on`) planned into waves; feeds in the same wave load in parallel threads |
| Feed options | Primary or composite keys, partition columns, `OPTIMIZE` with `ZORDER BY`, `VACUUM` retention, schema enforcement (`enforce_schema`), custom SQL selection (`FULL_LOAD` only) |
| Metadata | Row-level audit columns (`__x_run_id`, `__x_row_hash`, `__x_source_version`, …) and Delta table properties recording load progress |
| Platform | `config.ini` driven configuration, standard or rotating log files per run, a storage abstraction with a local-filesystem provider |
| Errors | One exception hierarchy (`HanduflowError`) with stable error codes ([docs/ERROR_CODES.md](docs/ERROR_CODES.md)) |

Designed but **not implemented** yet: system restore points ([docs/restore.md](docs/restore.md)).

## Architecture

```text
Orchestrator.run()
 ├─ SystemConfigurator      read config.ini, set up logging and storage, find feed YAMLs
 ├─ ValidationRunner        validate the directory, config.ini and every feed
 ├─ DataQualityManager      PRE_LOAD checks
 ├─ LoadManager             build load manifests → LoadPlanner (waves) → LoadDispatcher
 │    └─ load strategies    FULL_LOAD | APPEND_LOAD | INCREMENTAL_CDC | SCD_TYPE_2
 │                          source → staging table → target (one commit) → OPTIMIZE / VACUUM
 └─ DataQualityManager      POST_LOAD checks
```

Details: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Supported platforms

| | Supported |
|---|---|
| Python | 3.13 (`requires-python = ">=3.13"`; CI tests 3.13) |
| Spark | PySpark 4.1 – 4.x |
| Delta Lake | delta-spark 4.5 – 4.x (Delta tables are required for the change-feed load types) |
| Java | 17 or 21 (needed by Spark) |
| OS | Linux and macOS. On Windows, Spark needs Hadoop's `winutils.exe`; WSL2 is the simpler option. |

Tested in CI with Python 3.13, PySpark 4.3.0, delta-spark 4.5.0 and Java 21 on Ubuntu.

## Installation

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install "handu-flow[spark]"
```

On a managed Spark platform that already ships PySpark and Delta Lake, install without
the extra so the platform's own Spark is used: `pip install handu-flow`.

More options (extras, from source, from a wheel): [docs/INSTALLATION.md](docs/INSTALLATION.md).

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

A runnable example with three dependent feeds is in [examples/](examples/run_example.py).

## Configuration

- `config.ini`: `[DEFAULT]` (system name, environment), `[STAGING_LAYER]` (where staging
  tables go) and `[LOGGING]` (log type, location, level, rotation, retention).
- One YAML file per feed under `feed_configuration/`: `feed_meta`, `load_details`,
  `source`, `target`, `feed_specs` and `data_quality_checks`.

Every key, its type and its validation rule: [docs/CONFIGURATION.md](docs/CONFIGURATION.md).

## Load types

| Load type | Reads | Writes the target by |
|---|---|---|
| `FULL_LOAD` | the whole source (or a custom SQL selection) | overwriting it |
| `APPEND_LOAD` | rows inserted since the last load (Change Data Feed) | appending them |
| `INCREMENTAL_CDC` | changes since the last load, reduced to one per key | one `MERGE` (insert, update, delete) |
| `SCD_TYPE_2` | changes since the last load, reduced to one per key | one `MERGE` that closes old versions and opens new ones |

The full contract, including keys, re-runs, schema changes and source restores:
[docs/load-types.md](docs/load-types.md).

## Data quality checks

| Check | Fails a row when | Parameters |
|---|---|---|
| `null_check` | the column is NULL | `threshold` (optional) |
| `not_blank_check` | the column is empty or only whitespace (NULLs are left to `null_check`) | `threshold` (optional) |
| `duplicate_check` | the column's value occurs more than once | `threshold` (optional) |
| `range_check` | the value is outside `[from_inc, to_exc)` | `range`, `threshold` (optional) |
| `custom_check` | your SQL returns it | `sql_query_full_dataset`, `sql_query_fail_dataset`, `threshold` (optional) |

`threshold` is the fraction of failing rows tolerated (for example `0.1` = 10%); without
one, any failing row fails the check. A failed `PRE_LOAD` check stops the run before any
load. A failed `POST_LOAD` check fails the run after the loads.

## API overview

| Name | Purpose |
|---|---|
| `Orchestrator(spark, directory).run() -> RunResult` | Run the whole lifecycle |
| `RunResult(run_id, success, stage, reason)` | Outcome; `stage` is a `RunStage` |
| `SystemConfigurator(directory, spark)` | Read `config.ini` and build a `ConfigurationContext` |
| `ValidationRunner(context).run()` | Validate a project without loading anything |
| `DataQualityManager(context).run("PRE_LOAD")` | Run one phase of the data quality checks |
| `HanduflowError` and subclasses | Errors with `code`, `message` and context |

Full reference: [docs/API_REFERENCE.md](docs/API_REFERENCE.md).

## Errors and logging

- `run()` returns `success=False` with the stage and reason when validation or a data
  quality check fails. A load failure is logged and raised (`DataFlowError`, code
  `HF-DISPATCH-002`, with the original error chained).
- All handu-flow errors are `HanduflowError` subclasses with a stable `code`
  ([docs/ERROR_CODES.md](docs/ERROR_CODES.md)).
- Each run logs to `<directory>/<log_directory_name>/YYYY/MM/DD/<log_file_name>_<run_id>.log`
  through Python `logging`, with the logger named after `system_name`.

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

```bash
pip install -e ".[dev]"
pytest tests/unit                   # fast, no Spark session
pytest tests/integration            # Spark + Delta on small local tables
```

Details, including the opt-in scale tests: [docs/TESTING.md](docs/TESTING.md).

## Development

See [docs/DEVELOPMENT.md](docs/DEVELOPMENT.md) and [CONTRIBUTING.md](CONTRIBUTING.md).
Development happens on `dev`; `main` holds released code.

## Versioning and releases

handu-flow follows [Semantic Versioning](https://semver.org/). The version comes from the
Git tag (`vMAJOR.MINOR.PATCH`). Releases are started by hand and published to PyPI with
Trusted Publishing; see [docs/RELEASE_PROCESS.md](docs/RELEASE_PROCESS.md) and
[CHANGELOG.md](CHANGELOG.md).

## Security

Please report vulnerabilities privately as described in [SECURITY.md](SECURITY.md).

## Licence

MIT. See [LICENSE](LICENSE).

## Support

Bugs and feature requests: [GitHub issues](https://github.com/hhandoo/handu-flow/issues).
