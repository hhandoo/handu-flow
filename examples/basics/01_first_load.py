"""Copy one Delta table to another: the smallest complete project.

python examples/basics/01_first_load.py
"""

from local_setup import spark_and_project

from handuflow import Orchestrator

CUSTOMERS = """\
feed_meta:
  unique_identifier: "customers"
  vacuum_hours: 168

load_details:
  type: "FULL_LOAD"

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

    result = Orchestrator(spark, str(project)).run()

    print("success:", result.success)
    print("report: ", result.report_path)
    spark.table("curated.customers").select("customer_id", "name", "city").show()
    assert result.success and spark.table("curated.customers").count() == 2
