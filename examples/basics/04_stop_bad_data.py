"""A quality check stops the run before bad data reaches the target.

python examples/basics/04_stop_bad_data.py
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
    assert hf.run().success

    spark.sql("INSERT INTO raw.customers VALUES (2, 'Bo again', 'Milan')")  # id 2 twice
    result = hf.run()
    print("success:", result.success)
    print("stopped at:", result.stage)
    print("reason:", result.reason)
    assert not result.success and spark.table("curated.customers").count() == 2

    spark.sql("DELETE FROM raw.customers WHERE name = 'Bo again'")  # correct the source
    assert hf.run().success
    print("loaded again after the correction")
