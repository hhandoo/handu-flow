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

import uuid
from collections.abc import Iterator
from types import SimpleNamespace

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


class _Conf:
    def __init__(self, values: dict[str, str]) -> None:
        self.getAll = values

    def set(self, key: str, value: str) -> None:
        self.getAll = {**self.getAll, key: value}

    def unset(self, key: str) -> None:
        self.getAll = {k: v for k, v in self.getAll.items() if k != key}


def test_a_setting_the_caller_unset_is_unset_in_the_child() -> None:
    """A key of the SparkContext's configuration that the caller unset stays unset.

    Stand-in sessions: the shared test session has no such key that Spark lets a test
    change. newSession() starts from the context's configuration, as Spark's does.
    """
    context = {"spark.sql.ansi.enabled": "false", "spark.app.name": "x"}
    catalog = SimpleNamespace(currentCatalog=lambda: "spark_catalog")
    child = SimpleNamespace(conf=_Conf(dict(context)), catalog=catalog)
    caller = SimpleNamespace(
        conf=_Conf({"spark.app.name": "x"}), catalog=catalog, newSession=lambda: child
    )

    assert child_session(caller, {}) is child  # type: ignore[arg-type]

    assert "spark.sql.ansi.enabled" not in child.conf.getAll
    assert child.conf.getAll["spark.app.name"] == "x"


@pytest.mark.parametrize(
    "key", ["spark.sql.files.ignoreMissingFiles", "spark.sql.files.ignoreCorruptFiles"]
)
def test_a_fenced_write_never_skips_unreadable_files(spark: SparkSession, key: str) -> None:
    spark.conf.set(key, "true")
    try:
        assert child_session(spark, {}).conf.get(key) == "false"
        assert spark.conf.get(key) == "true"
    finally:
        spark.conf.unset(key)


def test_the_child_uses_the_callers_current_catalog(spark: SparkSession) -> None:
    """An address without a catalog means the caller's current catalog in both sessions."""
    name = f"hf_second_{uuid.uuid4().hex[:8]}"
    key = f"spark.sql.catalog.{name}"
    previous = spark.catalog.currentCatalog()
    settings = {
        key: "org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog",
        f"{key}.url": f"jdbc:derby:memory:{name}",
        f"{key}.driver": "org.apache.derby.jdbc.EmbeddedDriver",
    }
    for setting, value in settings.items():
        spark.conf.set(setting, value)
    try:
        spark.catalog.setCurrentCatalog(name)
        child = child_session(spark, {})
        assert child.catalog.currentCatalog() == name
        assert spark.catalog.currentCatalog() == name
    finally:
        spark.catalog.setCurrentCatalog(previous)
        for setting in settings:
            spark.conf.unset(setting)
    assert child_session(spark, {}).catalog.currentCatalog() == previous


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_a_target_created_under_the_lease_gets_the_session_table_defaults(
    rig: LeaseLoadRig, caller_settings: dict[str, str], load_type: str
) -> None:
    rig.create_source([(1, "a"), (2, "b")])

    result = rig.leased_load(load_type, "run-1")

    assert result.success
    detail = rig.spark.sql(f"DESCRIBE DETAIL {rig.target}").collect()[0]
    assert detail["properties"].get("delta.enableChangeDataFeed") == "true"
