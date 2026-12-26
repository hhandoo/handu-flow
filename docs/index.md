---
title: "handu-flow: Delta Lake loads in PySpark from YAML"
description: "Open-source Python library for Delta Lake ETL with PySpark: full, append, CDC and SCD Type 2 loads from YAML, with data quality checks."
---

![handu-flow logo](assets/android-chrome-192x192.png){ width="96" }

# handu-flow: Delta Lake loads in PySpark, described in YAML

handu-flow, the **F**ramework for **L**akehouse **O**rchestration and **W**orkflows, is an
open-source Python library that loads Delta Lake tables with Apache Spark.
You describe each feed in a YAML file: its source, target, load type, keys, checks and
dependencies. handu-flow validates the project, checks the data, loads independent feeds in
parallel, and writes each target through a staging table in one Delta commit.

```bash
pip install "handu-flow[spark]"
```

```python
from handuflow import Orchestrator

result = Orchestrator(spark, "/path/to/handuflow_dir").run()
print(result.success, result.stage, result.report_path)
```

![A load report: every feed as a block, connected to the feeds it reads from](assets/load-report.png)

It runs inside your Spark driver. It has no server and sends no telemetry.

**Status: beta.** It is tested on local Spark. Databricks, Unity Catalog, Spark Connect and cloud
object stores are not verified yet.

Developed by Harsh Handoo ([about](about.md)).

## What do you want to do?

| Task | Guide |
|---|---|
| Build a first pipeline from start to end | [Tutorial](guides/tutorial.md) |
| Keep the full history of a table | [SCD Type 2 on Delta Lake](guides/scd-type-2-delta-lake.md) |
| Load only what changed, with updates and deletes | [Incremental loads with the change feed](guides/incremental-load-change-data-feed.md) |
| Add new rows and never touch old ones | [Append-only loads](guides/append-only-load.md) |
| Stop bad data before it is loaded | [Data quality checks](guides/data-quality-checks.md) |
| Copy a feed file that is close to yours | [Feed recipes](guides/feed-recipes.md) |
| Run it every night, and check changes in CI | [Scheduling and CI](guides/scheduling-and-ci.md) |
| Watch it, tune it, get out of trouble | [Operations](guides/operations.md) |
| Run it on Databricks or Fabric (not verified yet) | [Cloud platforms](guides/cloud-platforms.md) |
| Put all tables back after a bad load | [System restore](restore.md) |

## The four load types

| Load type | The target holds |
|---|---|
| `FULL_LOAD` | a copy of the source |
| `APPEND_LOAD` | every row that was ever added |
| `INCREMENTAL_CDC` | the current state of the source, updated in place |
| `SCD_TYPE_2` | the current state and the history of every key |

Not sure which one? See [Choosing a load type](load-types.md#choosing-a-load-type).

## When it does not fit

- You need streaming. handu-flow loads in batches.
- You need to read from an API or a database. It loads from tables Spark can already read.
- You need several tables to change in one transaction. Each target commits on its own.

## Look something up

| Page | For |
|---|---|
| [User guide](USER_GUIDE.md) | The whole way from installing to production |
| [Installation](INSTALLATION.md) | Requirements, extras, Spark session setup |
| [Configuration](CONFIGURATION.md) | Every `config.ini` and feed YAML key |
| [Load types](load-types.md) | The exact contract of each load type |
| [Load report](RUN_REPORT.md) | The page and the JSON file each run writes |
| [API reference](API_REFERENCE.md) | Public classes and functions |
| [Error codes](ERROR_CODES.md) | Every `HF-*` code |
| [Questions and troubleshooting](FAQ.md) | Short answers |
| [Glossary](GLOSSARY.md) | The words used in these pages |
| [Architecture](ARCHITECTURE.md) | How a run works inside |
| [Development](DEVELOPMENT.md), [Testing](TESTING.md), [Release process](RELEASE_PROCESS.md) | For contributors and maintainers |

handu-flow is free software under the MIT licence. The code is on
[GitHub](https://github.com/hhandoo/handu-flow), the package on
[PyPI](https://pypi.org/project/handu-flow/).
