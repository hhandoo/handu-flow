"""Keep every version of a row: a slowly changing dimension of type 2.

python examples/basics/03_keep_history.py
"""

from local_setup import spark_and_project

from handuflow import Orchestrator

CUSTOMERS = """\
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
    assert hf.run().success

    spark.sql("UPDATE raw.customers SET city = 'Oslo' WHERE customer_id = 1")
    assert hf.run().success

    history = spark.table("curated.customers_history").where("customer_id = 1")
    print("customer 1, oldest version first:")
    history.select("city", "__x_valid_from", "__x_valid_to", "__x_is_current").orderBy(
        "__x_valid_from"
    ).show(truncate=False)
    assert [row.city for row in history.orderBy("__x_valid_from").collect()] == ["Paris", "Oslo"]
