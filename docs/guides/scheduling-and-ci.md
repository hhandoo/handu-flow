---
title: Schedule and validate Delta Lake loads (cron, Airflow, CI)
description: Run PySpark Delta Lake loads from cron, spark-submit or Airflow with clear exit codes, and validate the YAML project in CI before you merge.
---

# Schedule Delta Lake loads and validate them in CI

This page shows how to start PySpark loads into Delta Lake from a scheduler, so that the job fails
when the load fails, and how to check the load configuration in a pull request without touching
any data. The loads are described in YAML and run by [handu-flow](../index.md), an open-source
Python library. It has no scheduler of its own: it runs inside the Spark program you start.

What was tested: the Python scripts, the shell script and `spark-submit` ran on local Spark with
PySpark 4.3.0 and Delta Lake 4.5.0, and all output below is copied from those runs (long lines are
wrapped here). The Airflow DAG, the crontab line and the GitHub workflow file were **not** run.
Databricks, Unity Catalog, Spark Connect and cloud object stores are not verified with handu-flow
at all.

The page needs handu-flow 1.1.0 or newer: leases and the load report are not in 1.0.1
([changelog](../CHANGELOG.md)).

| You want to | Read |
|---|---|
| a script that tells the scheduler what went wrong | [The entry point](#the-entry-point) |
| start it with `spark-submit` | [spark-submit](#spark-submit) |
| start it every night | [cron](#cron) or [Airflow](#airflow) |
| find mistakes before the merge | [Validate in a pull request](#validate-in-a-pull-request) |
| know what happens when two runs overlap | [Overlapping runs](#overlapping-runs) |

## The example project

The scripts live next to the project folder, not in it. handu-flow checks the names of everything
in the project folder, so keep your own files out of it.

```text
my_loads/
├── .venv/
├── spark_session.py
├── setup_tables.py
├── run_load.py
├── run_load.sh
├── validate_project.py
└── sales_project/
    ├── config.ini
    └── feed_configuration/
        ├── customers/customers.yml
        └── orders/orders.yml
```

`sales_project/config.ini`:

```ini
[DEFAULT]
system_name = SalesHub
environment = dev

[STAGING_LAYER]
catalog = spark_catalog
namespace_comma_separated = staging
table_prefix = t_stg__
table_suffix = __s
format = delta

[LOGGING]
type = standard
log_directory_name = logs
log_file_name = sales
default_log_level = 20
log_retention_days = 30
```

`sales_project/feed_configuration/orders/orders.yml`:

```yaml
feed_meta:
  unique_identifier: "orders"
  vacuum_hours: 168

load_details:
  type: "INCREMENTAL_CDC"

source:
  catalog:
  namespace: ["raw"]
  name: "orders"
  format: "delta"

target:
  catalog:
  namespace: ["curated"]
  name: "orders"
  format: "delta"

feed_specs:
  primary_key: "order_id"

data_quality_checks:
  - check_group_identifier: "orders_ids"
    description: "order ids are present and unique"
    run_type: "PRE_LOAD"
    column: "order_id"
    checks:
      - name: "null_check"
      - name: "duplicate_check"
  - check_group_identifier: "orders_amounts"
    description: "amounts are not negative and not absurdly high"
    run_type: "PRE_LOAD"
    column: "amount"
    checks:
      - name: "range_check"
        range: {from_inc: 0, to_exc: 100000}
```

`customers.yml` has the same shape: `raw.customers` into `curated.customers_history`, type
`SCD_TYPE_2`, key `customer_id`, and the first check group on `customer_id`. The page works
without it, too.

All scripts use one function that builds the Spark session. It sets no master and no memory, so
that you can choose them when you start the job:

```python
# spark_session.py
"""One place that builds the Spark session, used by all scripts of this folder."""

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("sales-loads")
        .enableHiveSupport()
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()
```

To try the page on your own computer, create two small source tables first:

```python
# setup_tables.py
from spark_session import build_spark

spark = build_spark()
for name in ("raw", "curated", "staging"):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {name}")
spark.sql("""
    CREATE TABLE raw.orders (order_id BIGINT, customer_id INT, amount DECIMAL(10,2))
    USING delta TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
spark.sql("""
    CREATE TABLE raw.customers (customer_id INT, name STRING, city STRING)
    USING delta TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
spark.sql("INSERT INTO raw.orders VALUES (101, 1, 20.00), (102, 2, 35.50), (103, 1, 12.25)")
spark.sql("INSERT INTO raw.customers VALUES (1, 'Ada', 'Pune'), (2, 'Ben', 'Oslo')")
spark.stop()
```

New to the feed files? Start with the [tutorial](tutorial.md).

## The entry point

A scheduler looks at one thing: the exit code. `Orchestrator.run()` reports problems in two ways,
and a job script has to turn both into an exit code:

- it **returns** a result with `success=False` when validation or a data quality check stopped the
  run, when another run holds a target, or while runs are on hold after a restore;
- it **raises** an exception when a load failed, a check could not run, or `config.ini` cannot be
  used.

A script that only calls `run()` and ignores the result ends with exit code 0 although nothing was
loaded. That is the most important mistake to avoid.

```python
# run_load.py
"""Load one handu-flow project and tell the scheduler how it went."""

import argparse
import signal
import sys
from concurrent.futures import ThreadPoolExecutor

from handuflow import ConfigurationError, HanduflowError, Orchestrator, RunStage

from spark_session import build_spark

LOAD_FAILED = 1
EXIT_CODES = {
    RunStage.VALIDATION: 2,
    RunStage.PRE_LOAD_CHECKS: 3,
    RunStage.POST_LOAD_CHECKS: 4,
    RunStage.LOAD_LEASE: 5,
    RunStage.RESTORE_HOLD: 6,
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", help="the folder with config.ini")
    project = parser.parse_args().project

    spark = build_spark()

    # A scheduler that stops the job sends SIGTERM: cancel the Spark jobs that are running, then
    # wait until the run has ended and given its leases back.
    def stop(*_):
        spark.sparkContext.cancelAllJobs()
        sys.exit(143)

    signal.signal(signal.SIGTERM, stop)
    orchestrator = Orchestrator(spark, project)
    try:
        # In a thread of its own: Python handles signals in the main thread, and one that
        # interrupts a call to Spark there breaks the connection the run needs to clean up.
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(orchestrator.run).result()
    except ConfigurationError as error:
        print(f"CONFIGURATION: {error} {error.cause}", file=sys.stderr)
        return EXIT_CODES[RunStage.VALIDATION]
    except HanduflowError as error:
        print(f"LOAD FAILED: {error}\n  cause: {error.cause}", file=sys.stderr)
        print(f"report: {orchestrator.report_path}", file=sys.stderr)
        return LOAD_FAILED
    finally:
        spark.stop()

    if result.success:
        print(f"OK: run {result.run_id}, report: {result.report_path}")
        return 0
    print(f"STOPPED at {result.stage}: {result.reason}", file=sys.stderr)
    print(f"error code: {result.error_code}, report: {result.report_path}", file=sys.stderr)
    return EXIT_CODES.get(result.stage, LOAD_FAILED)


if __name__ == "__main__":
    sys.exit(main())
```

Run it:

```bash
python run_load.py sales_project
```

handu-flow writes its log to standard output as well as to its log file, so the scheduler keeps a
copy. The last line of a good run:

```text
OK: run 5ea07ad6-f557-4f4c-865b-9602da5834d4, report:
  sales_project/outbound/2026-12-26/5ea07ad6-f557-4f4c-865b-9602da5834d4/load_report.html
```

### What the exit codes mean

handu-flow does not define exit codes. These are the ones of the script above:

| Exit code | Meaning | Was anything loaded? | Start it again? |
|---|---|---|---|
| 0 | all feeds loaded, or had nothing new | yes | |
| 1 | a load failed, a check could not run, or an unexpected error | perhaps: each target commits on its own | after you corrected the cause |
| 2 | `config.ini` or a feed file is wrong | no | after you corrected the file |
| 3 | a `PRE_LOAD` check failed | no | after you corrected the data |
| 4 | a `POST_LOAD` check failed | yes, all feeds | look at the target first |
| 5 | another run holds a target | no | yes, later |
| 6 | runs are on hold after a restore | no | after the hold is released |
| 143 | the scheduler stopped the job | perhaps | yes |

Starting a run again is safe after every one of them: handu-flow stores the progress of a feed on
its target, and a load that was cut off is repeated without double or missing rows
([Re-runs](../load-types.md#re-runs)). For 1, 2 and 3 it does not help until the cause is gone.

### What a failure looks like

A negative amount in `raw.orders` fails the range check. Exit code 3, and on standard error:

```text
STOPPED at PRE_LOAD_CHECKS: [1] pre-load data quality check(s) failed, nothing was loaded.
error code: None, report:
  sales_project/outbound/2026-12-26/5dd0427b-8dc6-4a15-b18a-b4298c2d2c17/load_report.html
```

A source without the Change Data Feed. Exit code 1. The other feed of the run was loaded:

```text
LOAD FAILED: [HF-DISPATCH-002] One or more feeds of a load wave failed; later waves were not
  started. (wave=0, feeds=['customers'])
  cause: [HF-LOAD-011] The source has no Delta Change Data Feed (delta.enableChangeDataFeed is
    not true). Enable it with ALTER TABLE <source> SET TBLPROPERTIES (delta.enableChangeDataFeed
    = true). (feed='customers', source='`raw`.`customers`')
report: sales_project/outbound/2026-12-26/f46d7a7f-0692-4ec0-830b-25d73dff100b/load_report.html
```

A project folder that does not exist. Exit code 2, and there is no report, because there is no
project folder to write it to:

```text
CONFIGURATION: [HF-CONFIGURATION-002] Something went wrong while reading configuration file.
  [Errno 2] No such file or directory: 'no_such_project/config.ini'
```

So let the alert depend on the exit code, not on the report. The [operations
handbook](operations.md) shows how to get the details out of the report.

## spark-submit

`spark-submit` returns the exit code of the Python program in client mode, which is the default.
Delta Lake has to be on the command line: the setting `spark.jars.packages` in the Python code
comes too late, because the Java process is already running.

```bash
spark-submit \
  --master "local[2]" \
  --driver-memory 2g \
  --conf spark.sql.shuffle.partitions=4 \
  --packages io.delta:delta-spark_4.3_2.13:4.5.0 \
  run_load.py sales_project
```

This ran with exit code 0, and with exit code 2 for a project with a mistake in a feed file.

- The package name holds the Spark version (`4.3`), the Scala version (`2.13`) and the Delta Lake
  version (`4.5.0`). They must fit your Spark.
- `spark_session.py` is found because it lies next to `run_load.py`.
- `sales_project` is a folder on the driver's local disk. handu-flow reads the feed files and
  writes logs and reports there.
- Cluster managers and `--deploy-mode cluster` were not tested. In cluster mode the driver runs on
  another machine: the project folder must be there, and logs and reports stay there.

## cron

Cron starts jobs in your home folder with a very short `PATH` and without your virtual
environment. Put both right in a small script:

```bash
#!/usr/bin/env bash
# Started by cron. Cron knows neither your folder nor your virtual environment.
set -euo pipefail
cd "$(dirname "$0")"
source .venv/bin/activate
exec python run_load.py sales_project
```

It was run with an empty environment (`env -i`) and only `/usr/bin:/bin` in the `PATH`, which is
close to what cron does. Java must be in that `PATH`, or `JAVA_HOME` must be set in the script.

The crontab line, every night at 02:15 (example, not run):

```text
15 2 * * * /srv/my_loads/run_load.sh >> /srv/my_loads/cron.log 2>&1 || echo "sales load failed"
```

The `echo` at the end matters. The output goes to a file, so cron would send no mail; now it mails
that one line when the job fails, if mail is set up on the machine. Replace it by the command that
calls your alerting. Do not put `cron.log` into the project folder.

Cron starts the next run also when the last one still works. See [Overlapping
runs](#overlapping-runs).

## Airflow

> **Not tested with handu-flow.** This DAG was only checked for valid Python syntax. It uses basic
> Airflow features only. Try it in your own Airflow before you rely on it.

The simplest way is a `BashOperator` that starts the same script. Airflow then needs neither Spark
nor handu-flow in its own Python environment, and a non-zero exit code fails the task.

```python
# sales_project_load.py, in your DAG folder
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

FOLDER = "cd /srv/my_loads && "

with DAG(
    dag_id="sales_project_load",
    schedule="15 2 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
) as dag:
    validate = BashOperator(
        task_id="validate",
        bash_command=FOLDER + ".venv/bin/python validate_project.py sales_project",
    )
    load = BashOperator(
        task_id="load",
        bash_command=FOLDER + ".venv/bin/python run_load.py sales_project",
        retries=2,
        retry_delay=timedelta(minutes=25),
    )
    validate >> load
```

- The import is the one of Airflow 3. In Airflow 2 it is `airflow.operators.bash`.
- `max_active_runs=1` keeps two runs of this DAG apart.
- `catchup=False`: one run loads everything that changed since the last one. Runs for missed days
  would find nothing to do.
- `retry_delay` is longer than 20 minutes on purpose. A run that was killed leaves its leases
  behind for up to 20 minutes with the default settings, and a retry before that ends with exit
  code 5.
- The load is one task. Order the feeds with `depends_on` in the feed files, not with Airflow
  tasks: feeds of one project are planned and checked together.

A folder such as `/srv/my_loads` must exist on every worker that can get the task.

Databricks jobs are not covered here because handu-flow is not verified there yet; see [Cloud
platforms](cloud-platforms.md).

## Validate in a pull request

A misspelled key should be found in the review, not at 02:15. This script checks `config.ini` and
all feed files with the same rules as a real run. It reads no table and loads nothing:

```python
# validate_project.py
"""Check config.ini and all feed files of a project. Reads no table and loads nothing."""

import sys

from handuflow import ConfigurationError, SystemConfigurator, ValidationRunner
from pyspark.sql import SparkSession

project = sys.argv[1]
spark = SparkSession.builder.master("local[1]").appName("validate").getOrCreate()
try:
    configurator = SystemConfigurator(project, spark)
    configurator.configure()
except ConfigurationError as error:
    sys.exit(f"config.ini cannot be used: {error}")

results = ValidationRunner(configurator.get_configuration_context()).run()
failed = [result for result in results if not result.passed]
for result in failed:
    print(f"{result.error_code} {result.validation_name}: {result.message}")
print(f"{len(results) - len(failed)} of {len(results)} rules passed")
sys.exit(1 if failed else 0)
```

A correct project, exit code 0:

```text
$ python validate_project.py sales_project
...
7 of 7 rules passed
```

A project where `orders.yml` has `depend_on` instead of `depends_on`, exit code 1:

```text
HF-VALIDATION-111 Enforce Feed Meta: Feed configuration contains a key that is not part of its
  section. Unknown key 'feed_meta.depend_on' in
  broken_project/feed_configuration/orders/orders.yml. Did you mean 'depends_on'? Known keys:
  depends_on, lease_wait_seconds, pipeline, unique_identifier, vacuum_hours.
6 of 7 rules passed
```

The script needs a Spark session, because handu-flow looks up the name of the current catalog. A
plain local one is enough, without Delta Lake, so nothing is downloaded from Maven. It does need
Java. It writes a log file into the project folder: put `logs/` and `outbound/` into `.gitignore`.

### GitHub Actions

`.github/workflows/validate.yml` in the repository that holds your project. The workflow file
itself was not run on GitHub; the last command is the one shown above.

```yaml
name: Validate loads

on:
  pull_request:
    paths:
      - "sales_project/**"
      - "validate_project.py"

permissions:
  contents: read

jobs:
  validate:
    runs-on: ubuntu-latest
    timeout-minutes: 15
    steps:
      - uses: actions/checkout@v7
      - uses: actions/setup-python@v7
        with:
          python-version: "3.13"
      - uses: actions/setup-java@v4
        with:
          distribution: temurin
          java-version: "21"
      - run: pip install "handu-flow[spark]"
      - run: python validate_project.py sales_project
```

Install the same handu-flow version here as on the machine that loads, for example with a
`requirements.txt` that both use. The rules can differ between versions.

### What validation does not see

| Found in the pull request | Found only in a run |
|---|---|
| missing, unknown or misspelled keys in a feed file | a source table or column that does not exist |
| wrong value types and ranges | a source without the Change Data Feed |
| two feeds that write the same target | NULLs or duplicates in the key |
| unknown feeds and circles in `depends_on` | SQL that Spark cannot run |
| file and folder names that are not allowed | missing rights on a table |

Two things to know:

- A rule stops at its first problem. After a correction the next problem can appear.
- In `config.ini`, a misspelled section name and a misspelled optional key of `[LOGGING]`, such as
  `log_retention_day`, are not refused; the default is used instead
  ([Configuration](../CONFIGURATION.md)).

To find the second column before production, run the project against a small test copy of the
source tables with its own `config.ini`.

## Overlapping runs

Two runs of one project can meet: a slow night, a retry while the first try still works, or
someone who starts the job by hand. handu-flow puts a lease on every target table, so the second
run does not write. By default it stops at once, with exit code 5 and this message:

```text
STOPPED at LOAD_LEASE: [HF-LOAD-023] Another run holds the lease on the target table, so this
  run did not load it. Nothing was written. ...
```

(Cut here; the full message also names the holder.) To make the second run wait instead, add to
`config.ini`:

```ini
[LOAD_LEASE]
wait_seconds = 1800
```

In a test, a second run was started while the first one was loading. With this setting it waited,
then did its own work, and both ended with success.

The first load of a new target is an exception, because there is no table yet that could hold the
lease. When two runs met there in our test, one loaded the table and the other failed with
`HF-LOAD-022` (exit code 1). No row was loaded twice.

| Situation | Setting |
|---|---|
| a scheduler that never starts two runs, plus a rare manual run | the default: stop at once |
| two schedules that may meet | `wait_seconds` above the length of a normal run |
| jobs of other tools that write the same target | not protected: only handu-flow respects the lease |

**When the scheduler stops a job,** it normally sends the signal `SIGTERM`. Python ends at once on
it and gives nothing back, so `run_load.py` turns the signal into a normal exit. It cancels the
Spark jobs of that moment, which makes the run fail; when there is none, the run goes on to its
end. In our tests, with the signal at different stages of a run, the leases were always released
and the job ended with code 143, 3 to 49 seconds after the signal. A long load can need longer, and
some schedulers do not wait: then the leases stay. This was tested with `python run_load.py`, not
with `spark-submit`.

Keep the thread in `run_load.py`. Without it, a signal during the checks, or while a single feed
loads, broke the connection to Spark: the job ended with code 1 and the leases stayed.

`kill -9`, a lost machine or a full disk leaves the leases behind. They expire by themselves:
[Leases and stuck runs](operations.md#leases-and-stuck-runs) shows how to look at them and how to
end them sooner.

If you try this with two processes on your own computer, you may see another error first: the
small Derby database that a local Spark uses as its metastore can be opened by one process at a
time. It says `Another instance of Derby may have already booted the database`. It has nothing to
do with handu-flow; a shared metastore does not have this limit.

The exact guarantees and their limits are in [Load types](../load-types.md#overlapping-runs).

## Checklist

- The job script looks at `result.success` **and** lets exceptions fail the job.
- The alert depends on the exit code. It also fires when the job did not start at all.
- The pull request runs `validate_project.py`.
- Development and production have their own `config.ini`, with their own staging schema.
- Retries wait longer than a lease lasts, or `wait_seconds` is set.
- Someone knows what to do at exit code 5 and 6: [Operations handbook](operations.md).
