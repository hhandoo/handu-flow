---
title: Data quality checks for Delta tables in PySpark
description: Declare null, blank, duplicate, range and custom SQL checks for Delta tables in YAML, and stop a PySpark load when the data is bad. With tested examples.
---

# Data quality checks for Delta tables in PySpark

This page shows how to check Delta tables for NULLs, blanks, duplicates, values out of range and
anything you can write as SQL, and how to stop a PySpark load when a check fails.
[handu-flow](../index.md) is an open-source Python library that runs such checks from YAML,
before and after it loads a table.

You will build a small project, watch every kind of check pass, then break the data and watch
every kind fail. All examples ran on local Spark with PySpark 4.3.0 and Delta Lake 4.5.0, and the
output is copied from those runs. Databricks, Unity Catalog, Spark Connect and cloud object stores
are not verified.

## The checks

| Check | A row fails when | NULL |
|---|---|---|
| `null_check` | the column is NULL | fails |
| `not_blank_check` | the text is empty or only white space | passes |
| `duplicate_check` | another row has the same value in this column | passes |
| `range_check` | the value is below `from_inc`, or is `to_exc` or more | passes |
| `custom_check` | your own SQL query returns it | your SQL decides |

Checks are written in groups in the YAML file of a feed. A feed is one source table loaded into
one target table. `run_type` says when a group runs:

| `run_type` | Reads | When it fails |
|---|---|---|
| `PRE_LOAD` | the source, before the first load of the run | no feed is loaded |
| `POST_LOAD` | the target, after all loads of the run | the run fails, the loaded data stays |

Every feed needs at least one check group.

## Set up the example

You need Python 3.12 or newer, Java 17 or 21, and `pip install "handu-flow[spark]"`
([Installation](../INSTALLATION.md)). The scripts read the load report, which needs handu-flow
1.1.0 or newer ([changelog](../CHANGELOG.md)). Put these files in an empty folder:

```text
session.py
setup_tables.py
run_feeds.py
handuflow_dir/
├── config.ini
└── feed_configuration/
    ├── orders/orders.yml
    └── order_lines/order_lines.yml
```

```python
# session.py
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder.master("local[2]")
    .enableHiveSupport()
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
```

```python
# setup_tables.py
from session import spark

for name in ("raw", "curated", "staging"):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {name}")

spark.sql("""
    CREATE TABLE raw.customers USING delta AS
    SELECT * FROM VALUES (1, 'ana@example.com'), (2, 'ben@example.com'),
                         (3, 'cleo@example.com'), (4, 'dan@example.com') AS t(customer_id, email)
""")
spark.sql("""
    CREATE TABLE raw.orders USING delta AS
    SELECT CAST(id AS INT) AS order_id, CAST(id % 4 + 1 AS INT) AS customer_id, 'DE' AS country,
           CAST(id * 10 AS DECIMAL(10, 2)) AS amount, TIMESTAMP '2026-12-01 08:00:00' AS ordered_at
    FROM range(1, 11)
""")
spark.sql("""
    CREATE TABLE raw.order_lines USING delta AS
    SELECT order_id, line_no, 1 AS quantity, current_timestamp() - INTERVAL 2 HOURS AS loaded_at
    FROM VALUES (1, 1), (1, 2), (2, 1), (2, 2), (3, 1), (3, 2) AS t(order_id, line_no)
""")
```

```ini
# handuflow_dir/config.ini
[DEFAULT]
system_name = shop
environment = dev

[STAGING_LAYER]
catalog = spark_catalog
namespace_comma_separated = staging
table_prefix = stg_
table_suffix = _tmp
format = delta

[LOGGING]
type = standard
log_directory_name = logs
log_file_name = run
default_log_level = 20
```

`run_feeds.py` runs the project and prints each check from the JSON file of the
[load report](../RUN_REPORT.md):

```python
# run_feeds.py
import json
import sys
from pathlib import Path

from handuflow import Orchestrator
from session import spark

result = Orchestrator(spark, "handuflow_dir").run()
print("success:", result.success)
print("stage:  ", result.stage)
print("reason: ", result.reason)

report = json.loads(Path(result.report_path).with_suffix(".json").read_text(encoding="utf-8"))
for feed in report["feeds"]:
    print(f"\n{feed['id']}: {feed['status_text']}")
    for check in feed["checks"]:
        line = f"  {check['status']:<8}{check['group']:<20}{check['name']:<16}"
        if check["status"] in ("passed", "failed"):
            line += f"{check['rows_failed']:>3} of {check['rows_checked']:<3}"
            line += f"{check['failed_percent']:>7.2f}% (allowed {check['allowed_percent']:g}%)"
        print(line.rstrip())

sys.exit(0 if result.success else 1)
```

## One feed with all five checks

```yaml
# handuflow_dir/feed_configuration/orders/orders.yml
feed_meta:
  unique_identifier: "orders"
  vacuum_hours: 168

load_details:
  type: "FULL_LOAD"

source:
  namespace: ["raw"]
  name: "orders"
  format: "delta"

target:
  namespace: ["curated"]
  name: "orders"
  format: "delta"

feed_specs:
  primary_key: "order_id"

data_quality_checks:
  - check_group_identifier: "order_id_key"
    description: "order ids are present and unique"
    run_type: "PRE_LOAD"
    column: "order_id"
    checks:
      - name: "null_check"
      - name: "duplicate_check"

  - check_group_identifier: "country_filled"
    description: "at most 10% of the orders have a blank country"
    run_type: "PRE_LOAD"
    column: "country"
    checks:
      - name: "not_blank_check"
        threshold: 0.1

  - check_group_identifier: "amount_range"
    description: "0 <= amount < 10000"
    run_type: "PRE_LOAD"
    column: "amount"
    checks:
      - name: "range_check"
        range:
          from_inc: 0
          to_exc: 10000

  - check_group_identifier: "ordered_at_range"
    description: "orders are from 2026"
    run_type: "PRE_LOAD"
    column: "ordered_at"
    checks:
      - name: "range_check"
        range:
          from_inc: "2026-01-01 00:00:00"
          to_exc: "2027-01-01 00:00:00"
          spark_timestamp_format: "yyyy-MM-dd HH:mm:ss"

  - check_group_identifier: "customer_exists"
    description: "every customer_id is in raw.customers"
    run_type: "PRE_LOAD"
    column: "customer_id"
    checks:
      - name: "custom_check"
        sql_query_full_dataset: "SELECT * FROM raw.orders"
        sql_query_fail_dataset: |
          SELECT o.*
          FROM raw.orders AS o
          LEFT ANTI JOIN raw.customers AS c ON o.customer_id = c.customer_id
          WHERE o.customer_id IS NOT NULL
```

The last group is a referential integrity check, the foreign key check that Spark does not do for
you. A `custom_check` needs two queries: `sql_query_full_dataset` returns all rows, and
`sql_query_fail_dataset` returns the bad ones. handu-flow counts the rows of both.

## Composite keys, freshness and row counts

`duplicate_check` looks at one column. A key of several columns, the age of the data and the
size of a table are checks on more than one row, so they are a `custom_check` too:

```yaml
# handuflow_dir/feed_configuration/order_lines/order_lines.yml
feed_meta:
  unique_identifier: "order_lines"
  vacuum_hours: 168

load_details:
  type: "FULL_LOAD"

source:
  namespace: ["raw"]
  name: "order_lines"
  format: "delta"

target:
  namespace: ["curated"]
  name: "order_lines"
  format: "delta"

feed_specs:
  primary_key: "order_id"
  composite_key: ["order_id", "line_no"]

data_quality_checks:
  - check_group_identifier: "order_id_present"
    description: "first key column is present"
    run_type: "PRE_LOAD"
    column: "order_id"
    checks:
      - name: "null_check"

  - check_group_identifier: "line_no_present"
    description: "second key column is present"
    run_type: "PRE_LOAD"
    column: "line_no"
    checks:
      - name: "null_check"

  - check_group_identifier: "composite_key"
    description: "order_id and line_no together are unique"
    run_type: "PRE_LOAD"
    column: "order_id"
    checks:
      - name: "custom_check"
        sql_query_full_dataset: "SELECT DISTINCT order_id, line_no FROM raw.order_lines"
        sql_query_fail_dataset: |
          SELECT order_id, line_no
          FROM raw.order_lines
          GROUP BY order_id, line_no
          HAVING COUNT(*) > 1

  - check_group_identifier: "fresh"
    description: "the newest row is at most 24 hours old"
    run_type: "PRE_LOAD"
    column: "loaded_at"
    checks:
      - name: "custom_check"
        sql_query_full_dataset: "SELECT 1"
        sql_query_fail_dataset: |
          SELECT MAX(loaded_at) AS newest
          FROM raw.order_lines
          HAVING (MAX(loaded_at) >= current_timestamp() - INTERVAL 24 HOURS) IS NOT TRUE

  - check_group_identifier: "enough_rows"
    description: "the table has at least 5 rows"
    run_type: "PRE_LOAD"
    column: "order_id"
    checks:
      - name: "custom_check"
        sql_query_full_dataset: "SELECT 1"
        sql_query_fail_dataset: |
          SELECT COUNT(*) AS row_count
          FROM raw.order_lines
          HAVING COUNT(*) < 5
```

- **Composite key.** The queries count keys, not rows: "1 of 2" means that one of two different
  keys is there more than once. `GROUP BY` treats NULLs as equal, so also put a `null_check` on
  each key column.
- **Freshness and row counts.** These are yes-or-no questions about the whole table. The fail
  query returns one row when the answer is bad and none when it is good, and the full query is
  `SELECT 1`, so the result is "0 of 1" or "1 of 1".
- **`IS NOT TRUE`** matters for freshness. In an empty table `MAX(loaded_at)` is NULL. A plain
  `<` comparison would then return no row, and the check would pass.

`column` is required for a `custom_check` too, but there it is only a label in logs and reports.
Your SQL decides what is read.

## When all checks pass

```bash
python setup_tables.py
python run_feeds.py
```

handu-flow and Delta Lake also write log lines to the screen. They are left out of the output on
this page.

```text
success: True
stage:   COMPLETED
reason:  None

order_lines: Loaded
  passed  order_id_present    null_check        0 of 6     0.00% (allowed 0%)
  passed  line_no_present     null_check        0 of 6     0.00% (allowed 0%)
  passed  composite_key       custom_check      0 of 6     0.00% (allowed 0%)
  passed  fresh               custom_check      0 of 1     0.00% (allowed 0%)
  passed  enough_rows         custom_check      0 of 1     0.00% (allowed 0%)

orders: Loaded
  passed  order_id_key        null_check        0 of 10    0.00% (allowed 0%)
  passed  order_id_key        duplicate_check   0 of 10    0.00% (allowed 0%)
  passed  country_filled      not_blank_check   0 of 10    0.00% (allowed 10%)
  passed  amount_range        range_check       0 of 10    0.00% (allowed 0%)
  passed  ordered_at_range    range_check       0 of 10    0.00% (allowed 0%)
  passed  customer_exists     custom_check      0 of 10    0.00% (allowed 0%)
```

## When checks fail

Now add five bad orders: a NULL id, an id that exists already, an unknown customer, two blank
countries and a negative amount.

```python
# bad_orders.py
from session import spark

spark.sql("""
    INSERT INTO raw.orders
    SELECT order_id, customer_id, country, CAST(amount AS DECIMAL(10, 2)),
           TIMESTAMP '2026-12-02 08:00:00'
    FROM VALUES (NULL, 1, 'DE',  20.00),
                (3,    2, 'FR',  35.00),
                (11,  99, 'US',  12.50),
                (12,   3, '   ', 18.00),
                (13,   4, '',    -5.00) AS t(order_id, customer_id, country, amount)
""")
```

```bash
python bad_orders.py
python run_feeds.py
```

```text
success: False
stage:   PRE_LOAD_CHECKS
reason:  [5] pre-load data quality check(s) failed, nothing was loaded.

order_lines: Not loaded
  passed  order_id_present    null_check        0 of 6     0.00% (allowed 0%)
  passed  line_no_present     null_check        0 of 6     0.00% (allowed 0%)
  passed  composite_key       custom_check      0 of 6     0.00% (allowed 0%)
  passed  fresh               custom_check      0 of 1     0.00% (allowed 0%)
  passed  enough_rows         custom_check      0 of 1     0.00% (allowed 0%)

orders: Check failed, not loaded
  failed  order_id_key        null_check        1 of 15    6.67% (allowed 0%)
  failed  order_id_key        duplicate_check   2 of 15   13.33% (allowed 0%)
  failed  country_filled      not_blank_check   2 of 15   13.33% (allowed 10%)
  failed  amount_range        range_check       1 of 15    6.67% (allowed 0%)
  passed  ordered_at_range    range_check       0 of 15    0.00% (allowed 0%)
  failed  customer_exists     custom_check      1 of 15    6.67% (allowed 0%)
```

What to see here:

- **Nothing was loaded, not even `order_lines`**, whose checks all passed. One failed `PRE_LOAD`
  check stops every feed of the project.
- **All checks still ran.** A failed check does not end the stage, so you see every problem at
  once.
- **`duplicate_check` counts all rows that share a value.** Id 3 is there twice: two failed rows.
- **`run()` did not raise.** It returned `success=False`. See
  [Do not lose a failure](#do-not-lose-a-failure).

Next, repair most of the orders and break the order lines: a double key, a NULL in the key, old
data and too few rows.

```python
# bad_lines.py
from session import spark

spark.sql("""
    DELETE FROM raw.orders
    WHERE order_id IS NULL OR order_id IN (11, 13) OR (order_id = 3 AND amount = 35.00)
""")
spark.sql("""
    INSERT OVERWRITE raw.order_lines
    SELECT order_id, line_no, 1, current_timestamp() - INTERVAL 3 DAYS
    FROM VALUES (1, 1), (1, 1), (2, NULL) AS t(order_id, line_no)
""")
```

```bash
python bad_lines.py
python run_feeds.py
```

```text
success: False
stage:   PRE_LOAD_CHECKS
reason:  [4] pre-load data quality check(s) failed, nothing was loaded.

order_lines: Check failed, not loaded
  passed  order_id_present    null_check        0 of 3     0.00% (allowed 0%)
  failed  line_no_present     null_check        1 of 3    33.33% (allowed 0%)
  failed  composite_key       custom_check      1 of 2    50.00% (allowed 0%)
  failed  fresh               custom_check      1 of 1   100.00% (allowed 0%)
  failed  enough_rows         custom_check      1 of 1   100.00% (allowed 0%)

orders: Not loaded
  passed  order_id_key        null_check        0 of 11    0.00% (allowed 0%)
  passed  order_id_key        duplicate_check   0 of 11    0.00% (allowed 0%)
  passed  country_filled      not_blank_check   1 of 11    9.09% (allowed 10%)
  passed  amount_range        range_check       0 of 11    0.00% (allowed 0%)
  passed  ordered_at_range    range_check       0 of 11    0.00% (allowed 0%)
  passed  customer_exists     custom_check      0 of 11    0.00% (allowed 0%)
```

## Allow some bad rows with a threshold

Order 12 still has a blank country, yet `country_filled` passed: 1 of 11 rows is 9.09%, and
`threshold: 0.1` allows 10%. Before, 2 of 15 rows were 13.33%, which was too many.

- `threshold` is a fraction from 0 up to, but not including, 1. Write `0.1` for 10%; `10` is
  refused by the validation (`HF-VALIDATION-094`).
- Exactly the allowed share passes. The check fails above it.
- Without a threshold, one bad row fails the check.
- A threshold only accepts the bad rows. It does not remove them: they are loaded.
- On a "1 of 1" check a threshold has no use, because the result is always 0% or 100%.

## Check the target after the load

A `POST_LOAD` check reads the target. Use it for what only the load can show, and for tables that
handu-flow itself fills. Here `customers` is loaded first, then `customer_domains` reads its
target:

```yaml
# handuflow_dir/feed_configuration/customers/customers.yml
feed_meta:
  unique_identifier: "customers"
  vacuum_hours: 168

load_details:
  type: "FULL_LOAD"

source:
  namespace: ["raw"]
  name: "customers"
  format: "delta"

target:
  namespace: ["curated"]
  name: "customers"
  format: "delta"

feed_specs:
  primary_key: "customer_id"

data_quality_checks:
  - check_group_identifier: "email_unique"
    description: "no two customers share an email"
    run_type: "POST_LOAD"
    column: "email"
    checks:
      - name: "duplicate_check"

  - check_group_identifier: "same_row_count"
    description: "the target has as many rows as the source"
    run_type: "POST_LOAD"
    column: "customer_id"
    checks:
      - name: "custom_check"
        sql_query_full_dataset: "SELECT 1"
        sql_query_fail_dataset: |
          SELECT s.n AS source_rows, t.n AS target_rows
          FROM (SELECT COUNT(*) AS n FROM raw.customers) AS s
          CROSS JOIN (SELECT COUNT(*) AS n FROM curated.customers) AS t
          WHERE s.n <> t.n
```

```yaml
# handuflow_dir/feed_configuration/customer_domains/customer_domains.yml
feed_meta:
  unique_identifier: "customer_domains"
  depends_on: ["customers"]
  vacuum_hours: 168

load_details:
  type: "FULL_LOAD"

source:
  namespace: ["curated"]
  name: "customers"
  format: "delta"

target:
  namespace: ["curated"]
  name: "customer_domains"
  format: "delta"

feed_specs:
  primary_key: "customer_id"
  enforce_schema:
    type: "struct"
    fields:
      - {name: "customer_id", type: "integer", nullable: true, metadata: {}}
      - {name: "email", type: "string", nullable: true, metadata: {}}

data_quality_checks:
  - check_group_identifier: "domains_key"
    description: "customer ids are present"
    run_type: "POST_LOAD"
    column: "customer_id"
    checks:
      - name: "null_check"
```

Repair the order lines and add a customer whose email exists already:

```python
# bad_customer.py
from session import spark

spark.sql("""
    INSERT OVERWRITE raw.order_lines
    SELECT order_id, line_no, 1, current_timestamp()
    FROM VALUES (1, 1), (1, 2), (2, 1), (2, 2), (3, 1), (3, 2) AS t(order_id, line_no)
""")
spark.sql("INSERT INTO raw.customers VALUES (5, 'ana@example.com')")
```

```bash
python bad_customer.py
python run_feeds.py
```

The end of the output is left out here: `order_lines` and `orders` are loaded and pass.

```text
success: False
stage:   POST_LOAD_CHECKS
reason:  [1] post-load data quality check(s) failed, the loads are not undone.

customer_domains: Loaded
  passed  domains_key         null_check        0 of 5     0.00% (allowed 0%)

customers: Loaded, check failed
  failed  email_unique        duplicate_check   2 of 5    40.00% (allowed 0%)
  passed  same_row_count      custom_check      0 of 1     0.00% (allowed 0%)
```

All four feeds are loaded. The double email is now in `curated.customers`, and also in
`curated.customer_domains`: `POST_LOAD` checks run after the last feed, not after each one, so
they do not protect the feeds that read a bad table. When bad rows must not get in, check the
source with `PRE_LOAD`.

Running again does not help, because the checks run again even when there is nothing new to load
(`order_lines` and `orders` are left out again):

```text
success: False
stage:   POST_LOAD_CHECKS
reason:  [1] post-load data quality check(s) failed, the loads are not undone.

customer_domains: Nothing new
  passed  domains_key         null_check        0 of 5     0.00% (allowed 0%)

customers: Nothing new, check failed
  failed  email_unique        duplicate_check   2 of 5    40.00% (allowed 0%)
  passed  same_row_count      custom_check      0 of 1     0.00% (allowed 0%)
```

Correct the source and run again, or put all targets back with a
[system restore](../restore.md).

## Do not lose a failure

A failed check is a normal return value, not an exception. A job that only calls `run()` ends
with exit code 0, and the scheduler shows it as successful. Test `result.success`, as the last
line of `run_feeds.py` does. More about this: [Scheduling and CI](scheduling-and-ci.md).

A check that **cannot run** is something else: `run()` raises an error. Examples are a missing
table (`HF-DATA-QUALITY-010`), a missing column (`HF-DATA-QUALITY-011`) and SQL that does not work
(`HF-DATA-QUALITY-012`). In a `PRE_LOAD` check nothing is loaded in that case either.

| What happened | `run()` | Loaded |
|---|---|---|
| `PRE_LOAD` check failed | returns `success=False`, stage `PRE_LOAD_CHECKS` | nothing |
| `POST_LOAD` check failed | returns `success=False`, stage `POST_LOAD_CHECKS` | every feed |
| A check could not run | raises a `HanduflowError` | nothing before the load, every feed after it |

## Read the results

**In the browser.** Each run writes `load_report.html`; `result.report_path` has the path. Click a
feed to see its checks, or open the **Checks** table to sort and filter all of them.

**From the JSON.** `load_report.json` lies beside the page. One entry of
`report["feeds"][…]["checks"]`, from the first failed run:

```json
{
  "group": "country_filled",
  "description": "at most 10% of the orders have a blank country",
  "run_type": "PRE_LOAD",
  "column": "country",
  "name": "not_blank_check",
  "threshold": "0.1",
  "range": [],
  "sql": null,
  "status": "failed",
  "rows_checked": 15,
  "rows_failed": 2,
  "failed_percent": 13.333333333333334,
  "allowed_percent": 10.0,
  "table_version": 1
}
```

`status` is `passed`, `failed`, `error` (could not run) or `not_run`. The path is in
`Orchestrator.report_path` too, which also works when `run()` raised.

**From Python, without loading.** `DataQualityManager` runs only the checks, on the tables as they
are now, and returns one `CheckResult` for each:

```python
# only_checks.py
from handuflow import DataQualityManager, SystemConfigurator
from session import spark

configurator = SystemConfigurator("handuflow_dir", spark)
configurator.configure()
context = configurator.get_configuration_context()

for check in DataQualityManager(context).run("POST_LOAD"):
    print(check.feed_identifier, check.check_group_identifier, check.check_name,
          check.is_passed, f"{check.failed_rows}/{check.total_rows}")
```

```text
customer_domains domains_key null_check True 0/5
customers email_unique duplicate_check False 2/5
customers same_row_count custom_check True 0/1
```

The report holds the counts and the fail query of a `custom_check`, not the rows that failed. To see
those, run the query yourself. Protect the report folder all the same
([what it can hold](../RUN_REPORT.md#what-to-know)).

## Pitfalls

### PRE_LOAD on a table that another feed writes

All `PRE_LOAD` checks run before the first load. If `customer_domains` above had
`run_type: "PRE_LOAD"`, its check would read `curated.customers` before `customers` has filled it.
In the first run the table does not exist, and `run()` raises:

```text
handuflow.platform.exceptions.domains.data_quality.DataQualityError: [HF-DATA-QUALITY-010] The requested table was not found.
```

In later runs the check reads the rows of the **previous** run, so it can pass while bad rows are
loaded. Put a `POST_LOAD` check on the feed that writes the table instead.

### NULL passes most checks

NULL is not blank, not a duplicate and not out of range. Add a `null_check` when the column must
have a value. In your own SQL, `NOT IN` is a trap: with one NULL in the list it returns no rows,
so the check passes whatever the data is.

```python
# null_trap.py
from session import spark

orders = "(VALUES (1), (99)) AS o(customer_id)"
customers = "(VALUES (1), (NULL)) AS c(customer_id)"

not_in = f"SELECT * FROM {orders} WHERE customer_id NOT IN (SELECT customer_id FROM {customers})"
anti = f"SELECT * FROM {orders} LEFT ANTI JOIN {customers} ON o.customer_id = c.customer_id"
print("NOT IN finds   ", spark.sql(not_in).count())
print("ANTI JOIN finds", spark.sql(anti).count())
```

```text
NOT IN finds    0
ANTI JOIN finds 1
```

### An empty table passes

No rows means no bad rows. `null_check`, `not_blank_check`, `duplicate_check` and `range_check`
all pass on an empty table. Add a row count check like `enough_rows` when that would be wrong.

### Other pitfalls

- **Bounds of a range must have the same type.** `from_inc: 0` with `to_exc: 1.5` is refused
  (`HF-VALIDATION-102`); write `0.0` and `1.5`. Put dates in quotes and give
  `spark_timestamp_format`.
- **`to_exc` is not part of the range.** For "up to and including 100" on whole numbers write 101.
- **SQL in a `custom_check` names its tables itself.** Copying a group to another feed does not
  change the query. It must be one read-only query; `DELETE`, `INSERT` and the like are refused.
- **Other tables in your SQL can change while the check runs.** Only the feed's own table is
  guarded ([limits](../load-types.md#the-run-snapshot-and-its-limits)). `same_row_count` above can
  fail when a writer adds rows to `raw.customers` during the run.
- **Key columns of `INCREMENTAL_CDC` and `SCD_TYPE_2`** should have a `null_check` and a check for
  duplicates on the source. The load refuses such keys as well, but then the bad change is already
  in the change feed and [takes more steps to repair](../load-types.md#after-a-bad-key).

## More

- [data_quality_checks](../CONFIGURATION.md#data_quality_checks): every key, and exactly how each
  check compares and counts
- [DataQualityErrors](../ERROR_CODES.md#dataqualityerrors): all error codes of checks
- [Feed recipes](feed-recipes.md) and the [tutorial](tutorial.md): more complete projects
