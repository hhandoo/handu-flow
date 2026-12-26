"""Column checks read their table once, and work for every column name a table can have."""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any

import pytest
from pyspark.sql import SparkSession

from handuflow.data_quality.checks import DuplicateCheck, NotBlankCheck, NullCheck, RangeCheck

CHECKS: list[tuple[type, dict[str, Any], int]] = [
    (NullCheck, {}, 1),
    (NotBlankCheck, {}, 0),
    (DuplicateCheck, {}, 2),
    (RangeCheck, {"check_range": {"from_inc": 0, "to_exc": 3}}, 1),
]


def _last_execution(spark: SparkSession) -> int:
    """The id of the newest SQL execution (their number stops at 1000, the most Spark keeps)."""

    jvm: Any = spark._jsparkSession  # pyright: ignore[reportPrivateUsage]
    jvm.sparkContext().listenerBus().waitUntilEmpty()
    store = jvm.sharedState().statusStore()
    return int(store.executionsList(int(store.executionsCount()) - 1, 1).last().executionId())


@pytest.mark.parametrize(("check", "options", "failed"), CHECKS)
@pytest.mark.parametrize("column", ["v", "count", "a.b", "group", "x-y", "a`b"])
def test_a_check_works_for_any_column_name(
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
    check: type,
    options: dict[str, Any],
    failed: int,
    column: str,
) -> None:
    """`count` was ambiguous in duplicate_check; `a.b` was read as field b of a column a."""

    quoted = column.replace("`", "``")
    table = make_table([(1, 1), (2, 1), (3, 2), (4, 5), (5, None)], f"id INT, `{quoted}` INT")
    result = run_check(check, table, column, name="check", **options)
    assert (result.total_rows, result.failed_rows) == (5, failed)


@pytest.mark.parametrize(("check", "options", "failed"), CHECKS)
def test_a_check_is_one_query(
    spark: SparkSession,
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
    check: type,
    options: dict[str, Any],
    failed: int,
) -> None:
    """The total and the failed rows came from two or three scans of the whole table.

    On a table that is not a Delta table those scans could even see different rows.
    """

    table = make_table([(1, 1), (2, 1), (3, 2), (4, 5), (5, None)], "id INT, v INT")
    before = _last_execution(spark)
    result = run_check(check, table, "v", name="check", **options)
    assert (result.total_rows, result.failed_rows) == (5, failed)
    assert _last_execution(spark) - before == 1


def test_a_timestamp_bound_in_the_hour_that_clocks_repeat_is_exact(
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The bounds went through Python's local time, which cannot tell the two passes apart."""

    monkeypatch.setenv("TZ", "America/New_York")
    time.tzset()
    try:
        # 01:30 EST, the second 01:30 of that night; 01:45 EDT is 45 minutes before it.
        table = make_table([("2026-11-01 01:45:00 -04:00",)], "v STRING")
        result = run_check(
            RangeCheck,
            table,
            "v",
            name="range_check",
            check_range={
                "from_inc": "2026-11-01 01:30:00 -05:00",
                "to_exc": "2026-11-02 00:00:00 -05:00",
            },
            spark_timestamp_format="yyyy-MM-dd HH:mm:ss XXX",
        )
    finally:
        monkeypatch.undo()
        time.tzset()
    assert (result.total_rows, result.failed_rows) == (1, 1)


@pytest.mark.parametrize(
    ("low", "high"),
    [
        ("0001-01-01", "9999-12-31"),
        ("0001-01-01", "0001-01-03"),
        ("9999-12-29", "9999-12-31"),
        ("1500-03-01", "1500-03-03"),
        ("1582-10-04", "1582-10-15"),
    ],
)
def test_a_timestamp_bound_far_from_today_is_exact(
    make_table: Callable[..., str], run_check: Callable[..., Any], low: str, high: str
) -> None:
    """Python could not hold the first and last days, and moved dates before 1582."""

    # Two rows inside [low, high), and high itself.
    rows = [(f"{low} 00:00:00",), (f"{low} 23:59:59",), (f"{high} 00:00:00",)]
    result = run_check(
        RangeCheck,
        make_table(rows, "v STRING"),
        "v",
        name="range_check",
        check_range={"from_inc": f"{low} 00:00:00", "to_exc": f"{high} 00:00:00"},
        spark_timestamp_format="yyyy-MM-dd HH:mm:ss",
    )
    assert (result.total_rows, result.failed_rows) == (3, 1)


@pytest.mark.parametrize("zone", ["Europe/Berlin", "America/New_York"])
@pytest.mark.parametrize("type_", ["STRING", "TIMESTAMP_LTZ", "TIMESTAMP_NTZ"])
def test_range_bounds_in_a_session_whose_timestamps_have_no_zone(
    spark: SparkSession,
    database: str,
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
    zone: str,
    type_: str,
) -> None:
    """The bounds moved by the zone's offset: rows inside failed, and rows outside passed."""

    settings = {"spark.sql.timestampType": "TIMESTAMP_NTZ", "spark.sql.session.timeZone": zone}
    before = {key: spark.conf.get(key) for key in settings}
    try:
        for key, value in settings.items():
            spark.conf.set(key, value)
        inside = ["2024-01-01 00:00:00", "2024-01-01 23:30:00"]
        outside = ["2023-12-31 23:30:00", "2024-01-02 00:00:00", "2024-01-02 00:30:00"]
        table = make_table([(value,) for value in inside + outside], "v STRING")
        typed = f"{table}_{type_.lower()}"
        frame = spark.table(f"{database}.{table}").selectExpr(f"CAST(v AS {type_}) AS v")
        frame.write.format("delta").saveAsTable(f"{database}.{typed}")
        result = run_check(
            RangeCheck,
            typed,
            "v",
            name="range_check",
            check_range={"from_inc": "2024-01-01 00:00:00", "to_exc": "2024-01-02 00:00:00"},
            spark_timestamp_format="yyyy-MM-dd HH:mm:ss",
        )
    finally:
        for key, value in before.items():
            spark.conf.set(key, value)
    assert (result.total_rows, result.failed_rows) == (5, 3)


def test_an_applications_logging_setup_does_not_switch_the_silent_logger_on(
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging.config

    from handuflow.data_quality.base import _SILENT_LOGGER

    logging.config.dictConfig({"version": 1, "disable_existing_loggers": False})
    _SILENT_LOGGER.error("planned early")
    assert not caplog.records
