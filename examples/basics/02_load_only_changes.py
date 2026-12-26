"""Load only what changed since the last run: inserts, updates and deletes.

python examples/basics/02_load_only_changes.py
"""

from local_setup import spark_and_project

from handuflow import Orchestrator

CUSTOMERS = """\
feed_meta:
  unique_identifier: "customers"
  vacuum_hours: 168

load_details:
  type: "INCREMENTAL_CDC"

source:
  catalog:
  namespace: ["raw"]
  name: "customers"
  format: "delta"

target:
  catalog:
  namespace: ["curated"]
  name: "customers"
  format: "delta"

feed_specs:
  primary_key: "customer_id"

data_quality_checks:
  - check_group_identifier: "customer_ids"
    description: "every customer has an id, and only once"
    run_type: "PRE_LOAD"
    column: "customer_id"
    checks:
      - name: "null_check"
      - name: "duplicate_check"
"""

with spark_and_project({"customers": CUSTOMERS}) as (spark, project):
    spark.sql(
        "CREATE TABLE raw.customers (customer_id INT, name STRING, city STRING) USING delta "
        "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    )
    spark.sql("INSERT INTO raw.customers VALUES (1, 'Ada', 'Paris'), (2, 'Bo', 'Rome')")

    hf = Orchestrator(spark, str(project))
    assert hf.run().success  # the first run loads everything

    spark.sql("UPDATE raw.customers SET city = 'Oslo' WHERE customer_id = 1")
    spark.sql("DELETE FROM raw.customers WHERE customer_id = 2")
    spark.sql("INSERT INTO raw.customers VALUES (3, 'Cy', 'Bern')")
    assert hf.run().success  # this one reads only those three changes

    target = spark.table("curated.customers").select("customer_id", "name", "city")
    target.orderBy("customer_id").show()
    rows = [tuple(row) for row in target.orderBy("customer_id").collect()]
    assert rows == [(1, "Ada", "Oslo"), (3, "Cy", "Bern")]
