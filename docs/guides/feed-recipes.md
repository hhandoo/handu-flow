---
title: Delta Lake pipeline YAML examples to copy
description: Copy-and-paste YAML feed files for Delta Lake loads on PySpark, covering full, append, CDC and SCD Type 2 loads, keys, partitions, ZORDER and SQL.
---

# YAML feed file recipes for Delta Lake loads

This page has ready-made YAML examples for loading Delta Lake tables with PySpark: full
copies, appends, incremental upserts and SCD Type 2 history, each in a small and a full form.
They are for [handu-flow](../index.md), an open-source Python library that runs such loads
from one YAML file per table.

All recipes on this page were run together, as printed, as one project on local Spark (PySpark
4.3.0, delta-spark 4.5.0). Copy a file, change the table and column names, and run it. Every key is
explained in the [configuration reference](../CONFIGURATION.md#feed-yaml). The page needs
handu-flow 1.1.0 or newer ([changelog](../CHANGELOG.md)). New here? Start with the
[tutorial](tutorial.md).

| You need | Recipe |
|---|---|
| A copy of a table | [Full load](#full-load) |
| New rows only | [Append load](#append-load) |
| Upserts and deletes | [Incremental load](#incremental-load) |
| History of every change | [SCD Type 2](#scd-type-2) |
| A key of several columns | [Incremental load, full form](#incremental-load) |
| A partitioned target | [Append load, full form](#append-load) |
| `OPTIMIZE` with `ZORDER BY` | [Incremental load, full form](#incremental-load) |
| Fixed column types; nested columns | [Fixed column types](#fixed-column-types-and-nested-columns) |
| Your own `SELECT` | [Custom SQL](#custom-sql) |
| A feed that reads another feed's table | [Chained feeds](#chained-feeds) |
| To wait for another run | [Lease wait](#lease-wait-per-feed) |
| Dev, test and prod | [Several environments](#several-environments) |

## The project around the recipes

A project is a folder with a `config.ini`, a `feed_configuration/` folder and, for the SQL
recipes, a `sql/` folder. The first line of each file below is a comment with its place in the
project. Folder and file names must be lower snake_case.

```ini
; config.ini
[DEFAULT]
system_name = Shop
environment = dev

[STAGING_LAYER]
catalog = spark_catalog
namespace_comma_separated = staging
table_prefix = stg_
table_suffix = _s
format = delta

[LOGGING]
type = standard
log_directory_name = logs
log_file_name = shop
default_log_level = 30
```

To try the recipes, create these small source tables. `delta.enableChangeDataFeed` is needed by
every load type except `FULL_LOAD`.

```sql
CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS curated;
CREATE DATABASE IF NOT EXISTS staging;

CREATE TABLE raw.products (sku STRING, title STRING, category STRING, price STRING)
USING DELTA;
CREATE TABLE raw.events (
  event_id BIGINT, event_type STRING, event_date DATE,
  payload STRUCT<page: STRING, ms: INT>, tags ARRAY<STRING>)
USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true);
CREATE TABLE raw.customers (customer_id INT, name STRING, city STRING)
USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true);
CREATE TABLE raw.order_lines (
  order_id INT, line_no INT, customer_id INT, sku STRING, amount DECIMAL(10,2), order_date DATE)
USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true);

INSERT INTO raw.products VALUES
  ('A1', 'Lamp', 'home', '19.90'), ('B2', 'Desk', 'office', '149.00');
INSERT INTO raw.events VALUES
  (1, 'view', DATE'2026-12-01', named_struct('page', '/home', 'ms', 120), array('new')),
  (2, 'click', DATE'2026-12-02', named_struct('page', '/desk', 'ms', 80), array());
INSERT INTO raw.customers VALUES (1, 'Ada', 'Paris'), (2, 'Ben', 'Oslo'), (3, 'Cleo', 'Rome');
INSERT INTO raw.order_lines VALUES
  (100, 1, 1, 'A1', 19.90, DATE'2026-12-01'), (100, 2, 1, 'B2', 149.00, DATE'2026-12-01'),
  (101, 1, 2, 'A1', 39.80, DATE'2026-12-02');
```

## Full load

`FULL_LOAD` rewrites the target when the source has a new version. **It replaces an existing
table of that name, also one that another job filled**, so use a new name.

Minimal:

```yaml
# feed_configuration/products.yml
feed_meta: {unique_identifier: "products", vacuum_hours: 168}
load_details: {type: "FULL_LOAD"}
source: {namespace: ["raw"], name: "products", format: "delta"}
target: {namespace: ["curated"], name: "products", format: "delta"}
feed_specs: {primary_key: "sku"}
data_quality_checks:
  - check_group_identifier: "products_sku"
    description: "every product has a sku"
    run_type: "PRE_LOAD"
    column: "sku"
    checks: [{name: "null_check"}]
```

Nothing in this file can be left out: each section is required, and so is at least one check.
A `FULL_LOAD` does not use the key, but the file must still name one.

Full, with fixed types, partitions and checks before and after the load:

```yaml
# feed_configuration/products_typed.yml
feed_meta:
  unique_identifier: "products_typed"
  vacuum_hours: 720                 # keep 30 days of old versions
  pipeline: "nightly"               # a label only
load_details:
  type: "FULL_LOAD"
source:
  catalog:                          # empty: the session's current catalog
  namespace: ["raw"]
  name: "products"
  format: "delta"
target:
  catalog:
  namespace: ["curated"]
  name: "products_typed"
  format: "delta"
feed_specs:
  primary_key: "sku"
  partition_columns: ["category"]
  enforce_schema:
    type: "struct"
    fields:
      - {name: "sku", type: "string", nullable: false, metadata: {}}
      - {name: "category", type: "string", nullable: false, metadata: {}}
      - {name: "price", type: "decimal(10,2)", nullable: true, metadata: {}}
data_quality_checks:
  - check_group_identifier: "products_typed_sku"
    description: "sku is present and unique"
    run_type: "PRE_LOAD"
    column: "sku"
    checks: [{name: "null_check"}, {name: "not_blank_check"}, {name: "duplicate_check"}]
  - check_group_identifier: "products_typed_price"
    description: "at most 5 percent of prices outside 0 to 10000"
    run_type: "POST_LOAD"
    column: "price"
    checks:
      - {name: "range_check", range: {from_inc: 0, to_exc: 10000}, threshold: 0.05}
```

## Append load

`APPEND_LOAD` adds the rows that were inserted into the source. It ignores updates and deletes.
See the [append guide](append-only-load.md).

Minimal. Nested columns (`payload`, `tags`) are copied as they are:

```yaml
# feed_configuration/events.yml
feed_meta: {unique_identifier: "events", vacuum_hours: 168}
load_details: {type: "APPEND_LOAD"}
source: {namespace: ["raw"], name: "events", format: "delta"}
target: {namespace: ["curated"], name: "events", format: "delta"}
feed_specs: {primary_key: "event_id"}
data_quality_checks:
  - check_group_identifier: "events_id"
    description: "every event has an id"
    run_type: "PRE_LOAD"
    column: "event_id"
    checks: [{name: "null_check"}]
```

Full, partitioned by day:

```yaml
# feed_configuration/events_by_day.yml
feed_meta:
  unique_identifier: "events_by_day"
  vacuum_hours: 720
load_details:
  type: "APPEND_LOAD"
source: {namespace: ["raw"], name: "events", format: "delta"}
target: {namespace: ["curated"], name: "events_by_day", format: "delta"}
feed_specs:
  primary_key: "event_id"
  partition_columns: ["event_date"]
  optimize_command:
    enabled: true
    zorder_by: ["event_id"]
  enforce_schema:
    type: "struct"
    fields:
      - {name: "event_id", type: "long", nullable: false, metadata: {}}
      - {name: "event_type", type: "string", nullable: true, metadata: {}}
      - {name: "event_date", type: "date", nullable: false, metadata: {}}
data_quality_checks:
  - check_group_identifier: "events_by_day_id"
    description: "ids are present and unique"
    run_type: "PRE_LOAD"
    column: "event_id"
    checks: [{name: "null_check"}, {name: "duplicate_check"}]
  - check_group_identifier: "events_by_day_type"
    description: "only known event types"
    run_type: "POST_LOAD"
    column: "event_type"
    checks:
      - name: "custom_check"
        sql_query_full_dataset: "SELECT * FROM curated.events_by_day"
        sql_query_fail_dataset: >-
          SELECT * FROM curated.events_by_day WHERE event_type NOT IN ('view', 'click')
```

Do not partition on a column that can hold an empty text: such a row is refused with
`HF-LOAD-030`. Changing `partition_columns` later rewrites the whole target.

## Incremental load

`INCREMENTAL_CDC` keeps the target equal to the source with one `MERGE` per run. The key must be
unique and never `NULL`. See the [incremental load guide](incremental-load-change-data-feed.md).

Minimal:

```yaml
# feed_configuration/customers.yml
feed_meta: {unique_identifier: "customers", vacuum_hours: 168}
load_details: {type: "INCREMENTAL_CDC"}
source: {namespace: ["raw"], name: "customers", format: "delta"}
target: {namespace: ["curated"], name: "customers", format: "delta"}
feed_specs: {primary_key: "customer_id"}
data_quality_checks:
  - check_group_identifier: "customers_id"
    description: "ids are present and unique"
    run_type: "PRE_LOAD"
    column: "customer_id"
    checks: [{name: "null_check"}, {name: "duplicate_check"}]
```

Full, with a composite key, partitions, `OPTIMIZE ... ZORDER BY` and a lease wait:

```yaml
# feed_configuration/order_lines.yml
feed_meta:
  unique_identifier: "order_lines"
  vacuum_hours: 336
  lease_wait_seconds: 600
load_details:
  type: "INCREMENTAL_CDC"
source: {namespace: ["raw"], name: "order_lines", format: "delta"}
target: {namespace: ["curated"], name: "order_lines", format: "delta"}
feed_specs:
  primary_key: "order_id"                   # required, but replaced by the next line
  composite_key: ["order_id", "line_no"]    # the key that is used
  partition_columns: ["order_date"]
  optimize_command:
    enabled: true
    where: {order_date: "2026-12-01"}       # leave out to optimize the whole table
    zorder_by: ["customer_id"]
data_quality_checks:
  - check_group_identifier: "order_lines_order_id"
    description: "order_id is present, and (order_id, line_no) is unique"
    run_type: "PRE_LOAD"
    column: "order_id"
    checks:
      - name: "null_check"
      - name: "custom_check"
        sql_query_full_dataset: "SELECT order_id, line_no FROM raw.order_lines"
        sql_query_fail_dataset: >-
          SELECT order_id, line_no FROM raw.order_lines
          GROUP BY order_id, line_no HAVING count(*) > 1
  - check_group_identifier: "order_lines_line_no"
    description: "line_no is present"
    run_type: "PRE_LOAD"
    column: "line_no"
    checks: [{name: "null_check"}]
```

- `duplicate_check` looks at one column, so a composite key needs the `custom_check` above.
- `where` takes fixed values and partition columns only. There is no "last 7 days".
- `zorder_by` must not name a partition column.
- If one of these is wrong, the load stops with `HF-LOAD-007`. The data is in the target by then;
  only `OPTIMIZE` did not run.

## SCD Type 2

`SCD_TYPE_2` keeps a row for every version of a key. See the
[SCD Type 2 guide](scd-type-2-delta-lake.md).

Minimal:

```yaml
# feed_configuration/customers_history.yml
feed_meta: {unique_identifier: "customers_history", vacuum_hours: 168}
load_details: {type: "SCD_TYPE_2"}
source: {namespace: ["raw"], name: "customers", format: "delta"}
target: {namespace: ["curated"], name: "customers_history", format: "delta"}
feed_specs: {primary_key: "customer_id"}
data_quality_checks:
  - check_group_identifier: "customers_history_id"
    description: "ids are present and unique"
    run_type: "PRE_LOAD"
    column: "customer_id"
    checks: [{name: "null_check"}, {name: "duplicate_check"}]
```

Full, with history of chosen columns only and a check of the target:

```yaml
# feed_configuration/customer_city_history.yml
feed_meta:
  unique_identifier: "customer_city_history"
  vacuum_hours: 720
load_details:
  type: "SCD_TYPE_2"
source: {namespace: ["raw"], name: "customers", format: "delta"}
target: {namespace: ["curated"], name: "customer_city_history", format: "delta"}
feed_specs:
  primary_key: "customer_id"
  partition_columns: ["__x_is_current"]     # current rows apart from old ones
  optimize_command:
    enabled: true
    zorder_by: ["customer_id"]
  enforce_schema:                           # only these columns start a new version
    type: "struct"
    fields:
      - {name: "customer_id", type: "integer", nullable: false, metadata: {}}
      - {name: "city", type: "string", nullable: true, metadata: {}}
data_quality_checks:
  - check_group_identifier: "customer_city_history_id"
    description: "ids are present and unique"
    run_type: "PRE_LOAD"
    column: "customer_id"
    checks: [{name: "null_check"}, {name: "duplicate_check"}]
  - check_group_identifier: "customer_city_history_current"
    description: "one current row per customer"
    run_type: "POST_LOAD"
    column: "customer_id"
    checks:
      - name: "custom_check"
        sql_query_full_dataset: >-
          SELECT customer_id FROM curated.customer_city_history WHERE __x_is_current
        sql_query_fail_dataset: >-
          SELECT customer_id FROM curated.customer_city_history WHERE __x_is_current
          GROUP BY customer_id HAVING count(*) > 1
```

Do not put a `duplicate_check` on the key of the **target** here: a key with history occurs more
than once, and the check would fail.

## Fixed column types and nested columns

`enforce_schema` selects the listed columns, in that order, and casts them, as in
`products_typed.yml` above (`price` is text in the source). A value that does not fit stops the
load with `HF-LOAD-005`; it is never loaded as `NULL`. Extra decimals are not refused: `19.999` as
`decimal(10,2)` becomes `20.00`, and `2.9` as an `integer` becomes `2`.

**It has no array, map or struct types.** A field with one is refused in validation with
`HF-VALIDATION-055`. So choose one of these:

- leave `enforce_schema` out, and nested columns are copied as they are (`events.yml`);
- leave the nested column out of `fields` (`events_by_day.yml`);
- for a `FULL_LOAD`, flatten it with your own SQL and fix the types of the result:

```sql
-- sql/event_pages.sql
SELECT event_id, payload.page AS page, payload.ms AS ms, size(tags) AS tag_count
FROM raw.events
```

```yaml
# feed_configuration/event_pages.yml
feed_meta: {unique_identifier: "event_pages", vacuum_hours: 168}
load_details: {type: "FULL_LOAD"}
source: {namespace: ["raw"], name: "events", format: "delta"}
target: {namespace: ["curated"], name: "event_pages", format: "delta"}
feed_specs:
  primary_key: "event_id"
  custom_selection: {enabled: true, sql_file: "sql/event_pages.sql"}
  enforce_schema:
    type: "struct"
    fields:
      - {name: "event_id", type: "long", nullable: false, metadata: {}}
      - {name: "page", type: "string", nullable: true, metadata: {}}
      - {name: "ms", type: "long", nullable: true, metadata: {}}
      - {name: "tag_count", type: "integer", nullable: true, metadata: {}}
data_quality_checks:
  - check_group_identifier: "event_pages_id"
    description: "every event has an id"
    run_type: "PRE_LOAD"
    column: "event_id"
    checks: [{name: "null_check"}]
```

## Custom SQL

The SQL is always in a file; **a query written inside the YAML is not supported**. Without an
`sql_file` the feed is refused with `HF-VALIDATION-049`. It must be one read-only query, and works
with `FULL_LOAD` only. A relative path starts at the project folder. The recipe above and the next
one use it.

The target is loaded again when the query, or a Delta table it reads, changes. The details are in
[FULL_LOAD](../load-types.md#full_load).

## Chained feeds

The feed `customers` above writes `curated.customers`. This feed waits for it with `depends_on`
and joins it with another target:

```sql
-- sql/sales_by_city.sql
SELECT c.city, count(DISTINCT o.order_id) AS orders, sum(o.amount) AS amount
FROM curated.order_lines o JOIN curated.customers c ON c.customer_id = o.customer_id
GROUP BY c.city
```

```yaml
# feed_configuration/sales_by_city.yml
feed_meta:
  unique_identifier: "sales_by_city"
  vacuum_hours: 168
  depends_on: ["customers", "order_lines"]
load_details: {type: "FULL_LOAD"}
source: {namespace: ["curated"], name: "order_lines", format: "delta"}
target: {namespace: ["curated"], name: "sales_by_city", format: "delta"}
feed_specs:
  primary_key: "city"
  custom_selection: {enabled: true, sql_file: "sql/sales_by_city.sql"}
data_quality_checks:
  - check_group_identifier: "sales_by_city_city"
    description: "one row per city"
    run_type: "POST_LOAD"
    column: "city"
    checks: [{name: "null_check"}, {name: "duplicate_check"}]
```

Without SQL, a chained feed needs an `enforce_schema` with the columns to take, because the other
target also holds handu-flow's own `__x_` columns:

```yaml
# feed_configuration/customer_names.yml
feed_meta:
  unique_identifier: "customer_names"
  vacuum_hours: 168
  depends_on: ["customers"]
load_details: {type: "FULL_LOAD"}
source: {namespace: ["curated"], name: "customers", format: "delta"}
target: {namespace: ["curated"], name: "customer_names", format: "delta"}
feed_specs:
  primary_key: "customer_id"
  enforce_schema:
    type: "struct"
    fields:
      - {name: "customer_id", type: "integer", nullable: false, metadata: {}}
      - {name: "name", type: "string", nullable: true, metadata: {}}
data_quality_checks:
  - check_group_identifier: "customer_names_id"
    description: "ids are present and unique"
    run_type: "POST_LOAD"
    column: "customer_id"
    checks: [{name: "null_check"}, {name: "duplicate_check"}]
```

Use `POST_LOAD` checks here. A `PRE_LOAD` check runs before the first load, when the source of a
chained feed does not exist yet. If the second feed is not a `FULL_LOAD`, the first target also
needs the Change Data Feed
([rules](../load-types.md#feeds-that-read-another-feeds-target)).

## Lease wait per feed

A run reserves its targets with a [lease](../load-types.md#overlapping-runs). When another run
holds one, it stops at once with `HF-LOAD-023`, unless it may wait. `order_lines.yml` sets
`lease_wait_seconds: 600`. **The wait is for the whole run**: it uses the largest value among its
feeds. For one value for all, set `wait_seconds` in
[`[LOAD_LEASE]`](../CONFIGURATION.md#load_lease) of `config.ini`.

## Run the recipes

`spark` is a session with Delta Lake ([setup](../INSTALLATION.md#spark-session)).

```python
import json
from pathlib import Path

from handuflow import Orchestrator


def run(folder):
    result = Orchestrator(spark, folder).run()
    print(result.success, result.stage, result.reason)
    report = json.loads(Path(result.report_path).with_suffix(".json").read_text("utf-8"))
    for feed in sorted(report["feeds"], key=lambda f: (f["wave"], f["id"])):
        load = feed["load"]
        print(feed["wave"], feed["id"], feed["status"],
              load["rows_inserted"], load["rows_updated"], load["rows_deleted"])


run("shop")
```

```text
True COMPLETED None
0 customer_city_history loaded 3 0 0
0 customers loaded 3 0 0
0 customers_history loaded 3 0 0
0 event_pages loaded 2 0 0
0 events loaded 2 0 0
0 events_by_day loaded 2 0 0
0 order_lines loaded 3 0 0
0 products loaded 2 0 0
0 products_typed loaded 2 0 0
1 customer_names loaded 3 0 0
1 sales_by_city loaded 2 0 0
```

The columns are wave, feed, result, and rows inserted, updated and deleted. Now change the
sources and run again:

```sql
UPDATE raw.customers SET city = 'Lyon' WHERE customer_id = 1;
UPDATE raw.customers SET name = 'Benny' WHERE customer_id = 2;
DELETE FROM raw.customers WHERE customer_id = 3;
INSERT INTO raw.events VALUES
  (3, 'view', DATE'2026-12-03', named_struct('page', '/lamp', 'ms', 95), array('new'));
```

```text
True COMPLETED None
0 customer_city_history loaded 1 1 1
0 customers loaded 0 2 1
0 customers_history loaded 2 2 1
0 event_pages loaded 3 0 0
0 events loaded 1 0 0
0 events_by_day loaded 1 0 0
0 order_lines unchanged 0 0 0
0 products unchanged 0 0 0
0 products_typed unchanged 0 0 0
1 customer_names loaded 2 0 0
1 sales_by_city loaded 2 0 0
```

- `customers_history` closed two old versions, opened two new ones and ended the deleted customer.
- `customer_city_history` ignored the new name, because `name` is not in its `enforce_schema`.
- Each `FULL_LOAD` whose tables changed was written again as a whole, so it shows all its rows as
  inserted. Feeds with an unchanged source wrote nothing.

(Between these lines Delta may print its own `VACUUM` messages, such as `Deleted 0 files`. They are
left out here.)

## Several environments

handu-flow has no variables in feed files. `environment` in `config.ini` is a name for logs,
reports and restore points; **it does not change which tables are read or written**. Two ways
work:

- **The same table names everywhere.** Each environment has its own metastore, so the feed files
  are identical and only `config.ini` differs.
- **Different table names.** Keep a template folder and write one project per environment before
  the run. This uses only Python's standard library:

```python
from string import Template


def render(template, folder, **values):
    for source in Path(template).rglob("*"):
        if source.is_file():
            target = Path(folder) / source.relative_to(template)
            target.parent.mkdir(parents=True, exist_ok=True)
            text = Template(source.read_text("utf-8")).substitute(values)
            target.write_text(text, "utf-8")


render("shop_template", "shop_test", environment="test", suffix="_test")
render("shop_template", "shop_prod", environment="prod", suffix="")
```

In the template, write `environment = $environment` in `config.ini` and the schemas with the
suffix:

```yaml
# feed_configuration/products.yml
feed_meta: {unique_identifier: "products", vacuum_hours: 168}
load_details: {type: "FULL_LOAD"}
source: {namespace: ["raw$suffix"], name: "products", format: "delta"}
target: {namespace: ["curated$suffix"], name: "products", format: "delta"}
feed_specs: {primary_key: "sku"}
data_quality_checks:
  - check_group_identifier: "products_sku"
    description: "every product has a sku"
    run_type: "PRE_LOAD"
    column: "sku"
    checks: [{name: "null_check"}]
```

A name without a value stops `render` with a `KeyError`. Write `$$` for a real dollar sign. Give
each environment its own `environment` value: restore points are kept
[per system name and environment](../restore.md#what-is-guaranteed-and-what-is-not).

## Common mistakes

| Message | Reason |
|---|---|
| `HF-VALIDATION-111` | A key is misspelled or in the wrong section. |
| `HF-VALIDATION-066` | The feed has no `data_quality_checks`. |
| `HF-VALIDATION-105` | Two feeds write the same target. |
| `HF-VALIDATION-013` | A file in the project, such as `README.md`, is not lower snake_case. |
| `HF-LOAD-011` | The source has no Change Data Feed. |
| `HF-LOAD-015` | A chained feed has no `enforce_schema` and no SQL file. |

To find the validation errors before a run, [validate in CI](scheduling-and-ci.md). More answers
are in the [FAQ](../FAQ.md), and all codes in [ERROR_CODES.md](../ERROR_CODES.md).
