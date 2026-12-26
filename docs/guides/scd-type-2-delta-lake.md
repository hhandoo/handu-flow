---
title: SCD Type 2 on Delta Lake with PySpark
description: "Keep the full history of every row with SCD Type 2 on Delta Lake: one YAML file, PySpark, as-of queries, deletes, and a hand-written MERGE to compare."
---

# Slowly changing dimensions Type 2 on Delta Lake with PySpark

A customer moves to another city, and your table now shows only the new city. A slowly changing
dimension of Type 2 (SCD2) keeps the old row too, with the time it was valid.
[handu-flow](../index.md) is an open-source Python library that builds such a history table on
Delta Lake from one YAML file. This page shows the whole way, the queries you will need, and
the same thing as a hand-written `MERGE`.

Every example here was run on local Spark (PySpark 4.3.0, delta-spark 4.5.0). Databricks, Unity
Catalog, Spark Connect and cloud object stores are not verified with handu-flow yet.

## What SCD Type 2 is

The source holds one row per customer. When Ana moves, her row is overwritten. An SCD2 table
closes the old row and adds a new one:

| customer_id | city | valid from | valid to | current |
|---|---|---|---|---|
| 1 | Lisbon | 1 March | 9 June | no |
| 1 | Porto | 9 June | | yes |

Each row is one *version* of the key. "Where does Ana live?" reads the current row. "Where did
she live in April?" reads the row that was valid in April. An SCD Type 1 table keeps only the
last row; in handu-flow that is the load type `INCREMENTAL_CDC`
([guide](incremental-load-change-data-feed.md)).

## Step 1: a source with the Change Data Feed on

`SCD_TYPE_2` reads only what changed, so the source must be a Delta table with the Change Data
Feed (CDF) on. Run these statements one at a time with `spark.sql(...)`, in a session built like the
one in step 3 and started in the same folder, or adapt them to your own table:

```sql
CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS curated;
CREATE DATABASE IF NOT EXISTS staging;

CREATE TABLE raw.customers (customer_id INT, name STRING, city STRING)
USING delta
TBLPROPERTIES (delta.enableChangeDataFeed = true);

INSERT INTO raw.customers VALUES
  (1, 'Ana', 'Lisbon'), (2, 'Ben', 'Oslo'), (3, 'Chloe', 'Paris');
```

For a table that exists already:

```sql
ALTER TABLE raw.customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
```

## Step 2: the project folder

Install the library with `pip install "handu-flow[spark]"` (Python 3.12 or newer, Java 17
or 21; [details](../INSTALLATION.md)). Then create two files.

`handuflow_dir/config.ini`:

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

`handuflow_dir/feed_configuration/customers/customers.yml`:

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

The target table must not exist yet: handu-flow creates it. All keys are in the
[configuration reference](../CONFIGURATION.md#feed-yaml).

## Step 3: run it

`run_customers.py`:

```python
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from handuflow import Orchestrator

builder = (
    SparkSession.builder.appName("customers history")
    .enableHiveSupport()
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()

result = Orchestrator(spark, "handuflow_dir").run()
if not result.success:
    raise SystemExit(f"{result.stage}: {result.reason}")
print(result.stage)
```

After its log lines it prints:

```text
COMPLETED
```

The first run copies the whole source: one current version per key.

## The history table

Now Ana moves, and a new customer appears:

```sql
UPDATE raw.customers SET city = 'Porto' WHERE customer_id = 1;
INSERT INTO raw.customers VALUES (4, 'Dev', 'Pune');
```

Run `run_customers.py` again, then look at the target:

```sql
SELECT customer_id, name, city,
       date_trunc('second', __x_valid_from) AS __x_valid_from,
       date_trunc('second', __x_valid_to) AS __x_valid_to,
       __x_is_current, __x_is_deleted
FROM curated.customers_history
ORDER BY customer_id, __x_valid_from;
```

```text
+-----------+-----+------+-------------------+-------------------+--------------+--------------+
|customer_id|name |city  |__x_valid_from     |__x_valid_to       |__x_is_current|__x_is_deleted|
+-----------+-----+------+-------------------+-------------------+--------------+--------------+
|1          |Ana  |Lisbon|2026-12-26 08:56:18|2026-12-26 08:57:04|false         |false         |
|1          |Ana  |Porto |2026-12-26 08:57:04|NULL               |true          |false         |
|2          |Ben  |Oslo  |2026-12-26 08:56:18|NULL               |true          |false         |
|3          |Chloe|Paris |2026-12-26 08:56:18|NULL               |true          |false         |
|4          |Dev  |Pune  |2026-12-26 08:57:04|NULL               |true          |false         |
+-----------+-----+------+-------------------+-------------------+--------------+--------------+
```

The times are cut to seconds only to fit this page; the table holds microseconds. The two runs
were less than a minute apart here. In a nightly job they would be a day apart.

| Column | Meaning |
|---|---|
| `__x_valid_from` | Time of the load that added this version |
| `__x_valid_to` | Time of the load that closed it; `NULL` while it is current |
| `__x_is_current` | `true` for the one current version of a key |
| `__x_is_deleted` | `true` on the version that was closed because the source row was deleted |

The target also has columns such as `__x_run_id` and `__x_row_hash`
([all of them](../load-types.md#metadata-columns)).

**The validity times are load times, not business times.** handu-flow does not know that Ana
moved last Sunday. It knows when a run saw the change. If the source has a column with the
business date, it is copied like any other column and you can query it too.

## Queries you will need

### Current rows

```sql
SELECT customer_id, name, city
FROM curated.customers_history
WHERE __x_is_current
ORDER BY customer_id;
```

### All rows as of a point in time

The start is included and the end is not, so a key never gives two rows. The time below
lies between the two runs shown above; use times from your own table:

```sql
SELECT customer_id, name, city
FROM curated.customers_history
WHERE __x_valid_from <= TIMESTAMP '2026-12-26 08:56:41'
  AND (__x_valid_to > TIMESTAMP '2026-12-26 08:56:41' OR __x_valid_to IS NULL)
ORDER BY customer_id;
```

```text
+-----------+-----+------+
|customer_id|name |city  |
+-----------+-----+------+
|1          |Ana  |Lisbon|
|2          |Ben  |Oslo  |
|3          |Chloe|Paris |
+-----------+-----+------+
```

Do not use `BETWEEN`: it includes both ends, and at the exact time of a load a key would match
two versions. A timestamp literal is read in the time zone of the Spark session.

This is not Delta time travel. `VERSION AS OF` needs the old files of the table, which `VACUUM`
removes. An SCD2 table keeps versions as normal rows, so `vacuum_hours` does not shorten the
history.

### History of one key

```sql
SELECT city, __x_valid_from, __x_valid_to
FROM curated.customers_history
WHERE customer_id = 1
ORDER BY __x_valid_from;
```

```text
+------+--------------------------+--------------------------+
|city  |__x_valid_from            |__x_valid_to              |
+------+--------------------------+--------------------------+
|Lisbon|2026-12-26 08:56:18.291379|2026-12-26 08:57:04.432698|
|Porto |2026-12-26 08:57:04.432698|NULL                      |
+------+--------------------------+--------------------------+
```

### Join a fact to the version valid at that time

Three orders of Ana: before the first run, between the two runs, and after the second one.

```sql
CREATE TABLE raw.orders (order_id INT, customer_id INT, ordered_at TIMESTAMP) USING delta;

INSERT INTO raw.orders VALUES
  (100, 1, TIMESTAMP '2026-12-26 07:56:18'),
  (101, 1, TIMESTAMP '2026-12-26 08:56:41'),
  (102, 1, TIMESTAMP '2026-12-26 09:02:04');
```

```sql
SELECT o.order_id, o.ordered_at, c.city
FROM raw.orders o
LEFT JOIN curated.customers_history c
  ON c.customer_id = o.customer_id
 AND c.__x_valid_from <= o.ordered_at
 AND (c.__x_valid_to > o.ordered_at OR c.__x_valid_to IS NULL)
ORDER BY o.order_id;
```

```text
+--------+-------------------+------+
|order_id|ordered_at         |city  |
+--------+-------------------+------+
|100     |2026-12-26 07:56:18|NULL  |
|101     |2026-12-26 08:56:41|Lisbon|
|102     |2026-12-26 09:02:04|Porto |
+--------+-------------------+------+
```

Order 100 has no city: the history starts with the first run, and nothing is known about the
time before it. Use a `LEFT JOIN` so that such facts are not lost, and decide what they should
show.

## Deletes and re-inserts

Chloe is deleted at the source:

```sql
DELETE FROM raw.customers WHERE customer_id = 3;
```

After the next run she comes back with another city, and the job runs once more:

```sql
INSERT INTO raw.customers VALUES (3, 'Chloe', 'Lyon');
```

```sql
SELECT city,
       date_trunc('second', __x_valid_from) AS __x_valid_from,
       date_trunc('second', __x_valid_to) AS __x_valid_to,
       __x_is_current, __x_is_deleted
FROM curated.customers_history
WHERE customer_id = 3
ORDER BY __x_valid_from;
```

```text
+-----+-------------------+-------------------+--------------+--------------+
|city |__x_valid_from     |__x_valid_to       |__x_is_current|__x_is_deleted|
+-----+-------------------+-------------------+--------------+--------------+
|Paris|2026-12-26 08:56:18|2026-12-26 08:57:53|false         |true          |
|Lyon |2026-12-26 08:58:38|NULL               |true          |false         |
+-----+-------------------+-------------------+--------------+--------------+
```

The delete closed the Paris version and marked it. No row is removed. The re-insert opened a new
version, and between the two there is a gap: an as-of query for that time finds no Chloe.

To list the keys that are deleted now, look for keys without a current row. A `true` in
`__x_is_deleted` alone is not enough, as Chloe shows.

If the value of a key column changes, that is a delete of the old key and an insert of the new
one.

## Several changes between two runs

There is **one version per key per run**, not one per change. Ben moves twice before the job runs:

```sql
UPDATE raw.customers SET city = 'Bergen' WHERE customer_id = 2;
UPDATE raw.customers SET city = 'Tromso' WHERE customer_id = 2;
```

```sql
SELECT city, __x_valid_from, __x_valid_to, __x_is_current
FROM curated.customers_history
WHERE customer_id = 2
ORDER BY __x_valid_from;
```

```text
+------+--------------------------+-------------------------+--------------+
|city  |__x_valid_from            |__x_valid_to             |__x_is_current|
+------+--------------------------+-------------------------+--------------+
|Oslo  |2026-12-26 08:56:18.291379|2026-12-26 08:59:46.36969|false         |
|Tromso|2026-12-26 08:59:46.36969 |NULL                     |true          |
+------+--------------------------+-------------------------+--------------+
```

Bergen is not in the history. For the same reason:

- a value that changed and changed back between two runs adds no version;
- a row that was deleted and inserted again with the same values adds none;
- a row that was inserted and deleted again never appears.

If you need more steps, run more often. If you need every single change, use a source that only
adds rows (one per change) and load it with [`APPEND_LOAD`](append-only-load.md).

## Composite keys and tracked columns

Two needs in one example. The key has two columns, and a column that changes all the time must
not create versions:

```sql
CREATE TABLE raw.addresses
  (customer_id INT, kind STRING, city STRING, last_checked DATE)
USING delta
TBLPROPERTIES (delta.enableChangeDataFeed = true);

INSERT INTO raw.addresses VALUES
  (1, 'home', 'Porto', DATE '2026-01-10'),
  (1, 'work', 'Braga', DATE '2026-01-10');
```

The file `addresses.yml`, next to `customers.yml`, starts like that one, with `addresses` in place
of `customers`. From `feed_specs` on it is:

```yaml
feed_specs:
  primary_key: "customer_id"
  composite_key: ["customer_id", "kind"]
  enforce_schema:
    type: "struct"
    fields:
      - {name: "customer_id", type: "integer", nullable: false, metadata: {}}
      - {name: "kind", type: "string", nullable: false, metadata: {}}
      - {name: "city", type: "string", nullable: true, metadata: {}}

data_quality_checks:
  - check_group_identifier: "addresses_customer_id"
    description: "customer ids are present, and each customer and kind is unique"
    run_type: "PRE_LOAD"
    column: "customer_id"
    checks:
      - name: "null_check"
      - name: "custom_check"
        sql_query_full_dataset: "SELECT * FROM raw.addresses"
        sql_query_fail_dataset: >-
          SELECT customer_id, kind FROM raw.addresses
          GROUP BY customer_id, kind HAVING count(*) > 1
  - check_group_identifier: "addresses_kind"
    description: "kinds are present"
    run_type: "PRE_LOAD"
    column: "kind"
    checks:
      - name: "null_check"
```

- `composite_key` replaces `primary_key` as the key. `primary_key` must still be there.
- `duplicate_check` looks at one column, so a composite key needs the `custom_check` above.
- There is no "tracked columns" setting. Every column that is loaded is tracked.
  `enforce_schema` names the columns to load, and `last_checked` is not one of them.

Run once, then change the date of both rows and the city of one:

```sql
UPDATE raw.addresses SET last_checked = DATE '2026-02-10';
UPDATE raw.addresses SET city = 'Faro' WHERE customer_id = 1 AND kind = 'work';
```

```sql
SELECT customer_id, kind, city, __x_is_current
FROM curated.addresses_history
ORDER BY kind, __x_valid_from;
```

```text
+-----------+----+-----+--------------+
|customer_id|kind|city |__x_is_current|
+-----------+----+-----+--------------+
|1          |home|Porto|true          |
|1          |work|Braga|false         |
|1          |work|Faro |true          |
+-----------+----+-----+--------------+
```

The home address has a new date in the source, but still one version. The price: `last_checked`
is not in the target at all. handu-flow cannot keep a column and leave it untracked. Read such a
column from the source, or load it with a second feed of type `INCREMENTAL_CDC`.

Choose the columns before the first run. Adding a field to `enforce_schema` later, when the
source had it all along, stops the load until you ask for one comparison of the two tables
([rules](../load-types.md#schema-changes-in-the-source)). A column that is new in the source is
simply added to the target when `enforce_schema` is not used.

## Duplicate keys

SCD2 only makes sense when the key is unique in the source. Here a second row for Dev arrives:

```sql
INSERT INTO raw.customers VALUES (4, 'Dev', 'Mumbai');
```

The next run stops before it loads anything:

```text
PRE_LOAD_CHECKS: [1] pre-load data quality check(s) failed, nothing was loaded.
```

Correct the source and run again:

```sql
DELETE FROM raw.customers WHERE customer_id = 4 AND city = 'Mumbai';
```

```text
COMPLETED
```

That is enough here, because the source holds the key only once again and the extra row came in its
own commit. When **one** commit brought the same key twice, or a `NULL` key, that commit stays
in the change feed and the load stops with `HF-LOAD-018` or `HF-LOAD-017` also after the correction.
Then set `handuflow.nextLoadMode` on the target once, as described in
[After a bad key](../load-types.md#after-a-bad-key). **Do not drop the target**: its history
cannot be built again from the source.

## Late and out-of-order data

- **A change that reaches the source late** gets the time of the run that loaded it. handu-flow
  never puts a version into the past or changes a closed one.
- **Order means commit order.** The last commit to the source wins, not the highest value in a
  column such as `updated_at`. If your ingestion can write an older state over a newer one,
  stop that where the source is written.
- **A run that failed or was skipped** loses nothing. The next one loads all changes since the
  last loaded version, as one version per key.
- **A long pause** needs care: by default Delta refuses to read changes older than 7 days. Raise
  the retention of the source before a longer pause
  ([how](../load-types.md#source-versions-older-than-the-retention)).

## The same with a hand-written MERGE

You do not need a library for SCD2. This example compares the whole source with the target:

```sql
CREATE TABLE raw.suppliers (supplier_id INT, name STRING, city STRING)
USING delta
TBLPROPERTIES (delta.enableChangeDataFeed = true);

INSERT INTO raw.suppliers VALUES (1, 'Nordic Oy', 'Turku'), (2, 'Sol SA', 'Cadiz');

CREATE TABLE curated.suppliers_scd2 (
  supplier_id INT, name STRING, city STRING,
  valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN
) USING delta;
```

```sql
MERGE INTO curated.suppliers_scd2 t
USING (
  SELECT supplier_id AS merge_key, * FROM raw.suppliers
  UNION ALL
  SELECT NULL AS merge_key, s.*
  FROM raw.suppliers s
  JOIN curated.suppliers_scd2 c
    ON c.supplier_id = s.supplier_id AND c.is_current
  WHERE NOT (s.name <=> c.name AND s.city <=> c.city)
) s
ON t.supplier_id = s.merge_key AND t.is_current
WHEN MATCHED AND NOT (s.name <=> t.name AND s.city <=> t.city) THEN
  UPDATE SET valid_to = current_timestamp(), is_current = false
WHEN NOT MATCHED THEN
  INSERT (supplier_id, name, city, valid_from, valid_to, is_current)
  VALUES (s.supplier_id, s.name, s.city, current_timestamp(), NULL, true)
WHEN NOT MATCHED BY SOURCE AND t.is_current THEN
  UPDATE SET valid_to = current_timestamp(), is_current = false;
```

A changed row is in the `USING` part twice: once with its key, which closes the old version, and
once with a `NULL` key, which matches nothing and so inserts the new one. After one city changed,
one supplier was deleted and the same `MERGE` ran again:

```sql
UPDATE raw.suppliers SET city = 'Oulu' WHERE supplier_id = 1;
DELETE FROM raw.suppliers WHERE supplier_id = 2;
```

```sql
SELECT supplier_id, city, valid_from, valid_to, is_current
FROM curated.suppliers_scd2
ORDER BY supplier_id, valid_from;
```

```text
+-----------+-----+--------------------------+--------------------------+----------+
|supplier_id|city |valid_from                |valid_to                  |is_current|
+-----------+-----+--------------------------+--------------------------+----------+
|1          |Turku|2026-12-26 09:06:26.187087|2026-12-26 09:06:37.047896|false     |
|1          |Oulu |2026-12-26 09:06:37.047896|NULL                      |true      |
|2          |Cadiz|2026-12-26 09:06:26.187087|2026-12-26 09:06:37.047896|false     |
+-----------+-----+--------------------------+--------------------------+----------+
```

For one clean table this may be all you need. What it leaves to you, and what handu-flow does:

- **Re-run after a crash.** This `MERGE` is safe: it is one commit, and running it again changes
  nothing. But it reads the whole source in every run. To read only the changes, you must store the
  last loaded version somewhere and handle a crash between the two writes. handu-flow does that:
  it reads only changes after the first load and is [safe to run again](../load-types.md#re-runs).
- **Duplicate keys.** You must check for them. In our test, a new key that was in the source twice
  got two current rows without an error, and the next run of the `MERGE` failed. handu-flow stops
  the load before the target is written.
- **`NULL` keys.** You must check for them too. A row with a `NULL` key got a new version in every
  run, although nothing in it changed. handu-flow stops the load.
- **Deletes.** One clause, as above. It is right only when the source is complete: if it is empty or
  half loaded one night, the missing keys are closed. handu-flow reads deletes from the change
  feed, so a source that is emptied for real closes its keys there as well.
- **Two runs at once.** In our test Delta let one `MERGE` win and stopped the other with a conflict
  error, so no version was doubled. You must catch that error and try again. handu-flow takes a
  [lease](../load-types.md#overlapping-runs) on the target: the second run stops, or waits if you
  set that.
- **New columns.** You change the table, both comparisons and the insert list. handu-flow adds a new
  source column to the target.

handu-flow has its own costs: a project folder, a staging table for each target, extra columns
and commits, and a fixed time of some seconds per feed.

## Moving from a hand-written MERGE

An `SCD_TYPE_2` feed does not take over a table that handu-flow did not create; it stops with
`HF-LOAD-014`. (A `FULL_LOAD` feed would replace the table.) Do not work around that. Keep the old
table, let handu-flow build a new one, and join both in a view.

1. Run the old `MERGE` a last time, then switch the old job off.
2. Add a feed with a **new** target name. Here it is a copy of `customers.yml` from above with
   `suppliers` in place of `customers` and `supplier_id` in place of `customer_id`, so the target
   is `curated.suppliers_history`.
3. Run it. The first load gives every key one version that starts now.
4. Create the view. It ends the old current rows where the new table starts:

```sql
CREATE VIEW curated.suppliers_full_history AS
WITH cutover AS (
  SELECT min(__x_valid_from) AS at FROM curated.suppliers_history
)
SELECT supplier_id, name, city, valid_from,
       coalesce(valid_to, at) AS valid_to, false AS is_current
FROM curated.suppliers_scd2 CROSS JOIN cutover
UNION ALL
SELECT supplier_id, name, city, __x_valid_from, __x_valid_to, __x_is_current
FROM curated.suppliers_history;
```

```sql
SELECT supplier_id, city, valid_from, valid_to, is_current
FROM curated.suppliers_full_history
ORDER BY supplier_id, valid_from;
```

```text
+-----------+-----+--------------------------+--------------------------+----------+
|supplier_id|city |valid_from                |valid_to                  |is_current|
+-----------+-----+--------------------------+--------------------------+----------+
|1          |Turku|2026-12-26 09:06:26.187087|2026-12-26 09:06:37.047896|false     |
|1          |Oulu |2026-12-26 09:06:37.047896|2026-12-26 09:07:00.327504|false     |
|1          |Oulu |2026-12-26 09:07:00.327504|NULL                      |true      |
|2          |Cadiz|2026-12-26 09:06:26.187087|2026-12-26 09:06:37.047896|false     |
+-----------+-----+--------------------------+--------------------------+----------+
```

Supplier 1 has two Oulu rows that touch: the version was split at the change-over. As-of queries
still find one row for each time since the first version, never two. Keep a copy of the old table;
nothing else holds that history.

## Before production

- Keep the checks on the key ([data quality checks](data-quality-checks.md)).
- Let nothing else write the history table, and do not correct it by hand.
- Back it up. If it is dropped, the next run starts a new history from today's source.
- Decide how often to run: that is the finest step your history can show
  ([scheduling](scheduling-and-ci.md)).
- Personal data stays in closed versions after a delete at the source. If you must erase it, plan
  that yourself; the load does not do it.

## Read on

- [The full rules of `SCD_TYPE_2`](../load-types.md#scd_type_2)
- [Feed recipes](feed-recipes.md) and [operations](operations.md)
- [Going back after a bad load](../restore.md)
- [FAQ](../FAQ.md) and [glossary](../GLOSSARY.md)
