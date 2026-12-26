"""A run leaves the caller's session active, so the caller's own writes are not skipped.

The lease commits run in child sessions that carry a Delta transaction id. A child left
active made ``SparkSession.getActiveSession()`` return it, and Delta then silently skipped
the caller's later appends, because they repeated a transaction it had already seen.
"""

from __future__ import annotations

import pytest
from hf_lease_load_helpers import LOAD_TYPES, LeaseLoadRig
from pyspark.sql import SparkSession

from handuflow.data_flow_manager.lease import TXN_APP_ID_CONF


# The other load types change or remove target rows, so only APPEND_LOAD has an
# append-only target.
@pytest.mark.parametrize(
    ("load_type", "append_only"),
    [*((load_type, False) for load_type in LOAD_TYPES), ("APPEND_LOAD", True)],
)
def test_the_callers_writes_after_a_run_are_kept(
    rig: LeaseLoadRig, load_type: str, append_only: bool
) -> None:
    spark = rig.spark
    rig.create_source([(1, "a"), (2, "b")])
    rig.leased_load(load_type, "first")
    if append_only:
        spark.sql(f"ALTER TABLE {rig.target} SET TBLPROPERTIES ('delta.appendOnly' = 'true')")
    rig.insert([(3, "c")])
    leases = rig.leases("second")
    assert leases.get(rig.target).renew()
    rig.load(load_type, "second", run_leases=leases)
    leases.release_all()

    active = SparkSession.getActiveSession()
    assert active is not None
    assert active.conf.get(TXN_APP_ID_CONF, None) is None
    own = f"{rig.source_db}.own"
    spark.sql(f"CREATE TABLE {own} (x INT) USING DELTA")
    for value in range(3):
        frame = active.createDataFrame([(value,)], "x INT")
        frame.write.format("delta").mode("append").saveAsTable(own)
    assert spark.table(own).count() == 3
    assert spark.table(rig.target).count() == 3


@pytest.mark.parametrize(
    "column",
    ["INT NOT NULL", "STRUCT<a: INT NOT NULL> NOT NULL", "MAP<STRING, INT>", "VARIANT", "CHAR(3)"],
)
def test_the_lease_works_on_an_append_only_target_of_any_type(
    rig: LeaseLoadRig, column: str
) -> None:
    spark = rig.spark
    spark.sql(f"CREATE DATABASE {rig.target_db}")
    spark.sql(
        f"CREATE TABLE {rig.target} (`c.``d` {column}) USING DELTA TBLPROPERTIES "
        "('delta.appendOnly' = 'true', 'delta.columnMapping.mode' = 'name')"
    )
    leases = rig.leases("run")
    lease = leases.get(rig.target)
    assert lease.renew()
    lease.check("append")
    leases.release_all()
    assert lease.release_error is None
    assert spark.table(rig.target).count() == 0
