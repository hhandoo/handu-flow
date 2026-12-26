"""Put all tables back to the state after an earlier run, together.

python examples/basics/05_restore_the_system.py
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

HISTORY = """\
feed_meta:
  unique_identifier: "customers_history"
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

with spark_and_project({"customers": CUSTOMERS, "history": HISTORY}) as (spark, project):
    spark.sql(
        "CREATE TABLE raw.customers (customer_id INT, name STRING, city STRING) USING delta "
        "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    )
    spark.sql("INSERT INTO raw.customers VALUES (1, 'Ada', 'Paris'), (2, 'Bo', 'Rome')")

    def show(when: str) -> list[int]:
        counts = [spark.table(f"curated.{t}").count() for t in ("customers", "customers_history")]
        print(f"{when}: customers={counts[0]} customers_history={counts[1]}")
        return counts

    hf = Orchestrator(spark, str(project))
    good = hf.run()
    print("restore point of the good run:", good.restore_point_id)
    before = show("after the good run")

    # Someone empties half of the source, and the next run follows it faithfully.
    spark.sql("DELETE FROM raw.customers WHERE customer_id = 2")
    spark.sql("UPDATE raw.customers SET city = 'unknown'")
    assert hf.run().success
    show("after the bad run ")

    # 1. Ask first. This changes nothing.
    check = hf.validate_restore_point(good.restore_point_id)
    print("can be restored:", check.restorable, check.problems, check.warnings)

    # 2. Put both tables back, or neither.
    hf.restore(good.restore_point_id, initiated_by="example")
    assert show("after the restore ") == before

    # 3. Runs load nothing until you say so. That gives you time to correct the source.
    held = hf.run()
    print("a run now:", held.success, held.stage, held.error_code)
    assert held.error_code == "HF-RESTORE-001"
    spark.sql("UPDATE raw.customers SET city = 'Paris' WHERE customer_id = 1")
    spark.sql("INSERT INTO raw.customers VALUES (2, 'Bo', 'Rome')")

    # 4. Release the hold, and go on as usual.
    hf.release_restore_hold(released_by="example")
    assert hf.run().success
    print(
        [tuple(r) for r in spark.table("curated.customers").select("customer_id", "city").collect()]
    )

    for event in hf.restore_history():
        print(event.sequence, event.event, event.initiated_by)
