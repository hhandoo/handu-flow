"""A fenced write runs with the caller's session settings (defect found in the QA regression).

Fenced writes (every MERGE and every first create under the run's target lease) run in
a child session from ``spark.newSession()``, which starts without the caller's runtime
SQL settings. A load under the lease then ran with Spark's defaults: another time
zone, ANSI mode and case sensitivity, and none of the caller's Delta table-property
defaults. The QA diamond test showed it: a target created under the lease lacked the
change data feed that the session default asks for, so the next wave failed with
HF-LOAD-011. The oracles here are Spark's and Delta's own: the child session's conf
and the created table's properties from DESCRIBE DETAIL.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from hf_lease_load_helpers import LOAD_TYPES, LeaseLoadRig
from pyspark.sql import SparkSession

from handuflow.data_flow_manager.lease import (
    TXN_APP_ID_CONF,
    TXN_VERSION_CONF,
    USER_METADATA_CONF,
    child_session,
)

CDF_DEFAULT = "spark.databricks.delta.properties.defaults.enableChangeDataFeed"

CALLER_SETTINGS = {
    "spark.sql.session.timeZone": "Asia/Kolkata",
    "spark.sql.ansi.enabled": "false",
    "spark.sql.caseSensitive": "true",
    "spark.sql.legacy.timeParserPolicy": "CORRECTED",
    CDF_DEFAULT: "true",
}


@pytest.fixture
def caller_settings(spark: SparkSession) -> Iterator[dict[str, str]]:
    previous = {key: spark.conf.get(key, None) for key in CALLER_SETTINGS}
    for key, value in CALLER_SETTINGS.items():
        spark.conf.set(key, value)
    yield CALLER_SETTINGS
    for key, old in previous.items():
        if old is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, old)


def test_a_child_session_has_the_callers_settings_and_the_caller_is_unchanged(
    spark: SparkSession, caller_settings: dict[str, str]
) -> None:
    txn = {TXN_APP_ID_CONF: "handuflow:lease", TXN_VERSION_CONF: "42", USER_METADATA_CONF: "m"}
    before = {key: spark.conf.get(key, None) for key in txn}

    child = child_session(spark, txn)

    for key, value in caller_settings.items():
        assert child.conf.get(key, None) == value, key
    for key, value in txn.items():
        assert child.conf.get(key, None) == value, key
    # The caller's session never gets the commit confs.
    assert {key: spark.conf.get(key, None) for key in txn} == before


def test_the_commit_confs_win_over_the_same_keys_in_the_caller(spark: SparkSession) -> None:
    previous = spark.conf.get(USER_METADATA_CONF, None)
    spark.conf.set(USER_METADATA_CONF, "caller")
    try:
        child = child_session(spark, {USER_METADATA_CONF: "fenced"})
        assert child.conf.get(USER_METADATA_CONF) == "fenced"
        assert spark.conf.get(USER_METADATA_CONF) == "caller"
    finally:
        if previous is None:
            spark.conf.unset(USER_METADATA_CONF)
        else:
            spark.conf.set(USER_METADATA_CONF, previous)


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_a_target_created_under_the_lease_gets_the_session_table_defaults(
    rig: LeaseLoadRig, caller_settings: dict[str, str], load_type: str
) -> None:
    rig.create_source([(1, "a"), (2, "b")])

    result = rig.leased_load(load_type, "run-1")

    assert result.success
    detail = rig.spark.sql(f"DESCRIBE DETAIL {rig.target}").collect()[0]
    assert detail["properties"].get("delta.enableChangeDataFeed") == "true"
