"""Stage 3: the five data quality checks, run directly on real Spark tables.

These tests build the CheckObj the manager would build and call the check
class, so they test each check's logic even while the manager cannot parse feeds.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from handuflow.data_quality.checks import (
    CustomCheck,
    DuplicateCheck,
    NotBlankCheck,
    NullCheck,
    RangeCheck,
)
from handuflow.data_quality.dataclass import CheckDC, CheckResult
from handuflow.platform.exceptions import DataQualityError, DataQualityErrors

COLUMN_CHECKS = [NullCheck, NotBlankCheck, DuplicateCheck, RangeCheck]


def _counts(result: CheckResult) -> tuple[int, int, int]:
    return result.total_rows, result.passed_rows, result.failed_rows


# ------------------------------------------------------------------ null_check


def test_null_check_counts_null_rows(
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
    database: str,
) -> None:
    """
    Every null in the column is a failed row; the result describes the check fully.
    """
    table = make_table([(1, "a"), (2, None), (3, None), (4, "d")], "id INT, name STRING")

    result = run_check(NullCheck, table, "name", name="null_check")

    assert result == CheckResult(
        check_group_identifier="orders_dq",
        description="group description",
        run_type="PRE_LOAD",
        check_name="null_check",
        column="name",
        table_name=f"`{database}`.`{table}`",
        total_rows=4,
        passed_rows=2,
        failed_rows=2,
        pass_pct=50.0,
        fail_pct=50.0,
        threshold_pct=0.0,
        is_passed=False,
    )


def test_null_check_passes_without_nulls(
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
) -> None:
    """
    Empty strings are not nulls.
    """
    table = make_table([(1, "a"), (2, ""), (3, " ")], "id INT, name STRING")

    result = run_check(NullCheck, table, "name")

    assert (_counts(result), result.is_passed) == ((3, 3, 0), True)


# ------------------------------------------------------------- not_blank_check


def test_not_blank_check_counts_empty_and_space_only_values(
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
) -> None:
    """
    "" and "   " are blank; nulls are the null_check's job and are not counted here.
    """
    table = make_table(
        [(1, "a"), (2, ""), (3, "   "), (4, None), (5, " b ")], "id INT, name STRING"
    )

    result = run_check(NotBlankCheck, table, "name")

    assert (_counts(result), result.is_passed) == ((5, 3, 2), False)


# ------------------------------------------------------------- duplicate_check


def test_duplicate_check_counts_every_row_of_a_repeated_value(
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
) -> None:
    """
    All rows that share a value with another row fail, not only the extra copies.
    """
    table = make_table([(1,), (1,), (2,), (3,), (3,), (3,)], "id INT")

    result = run_check(DuplicateCheck, table, "id")

    assert (_counts(result), result.is_passed) == ((6, 1, 5), False)


def test_duplicate_check_passes_on_unique_values(
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
) -> None:
    """
    A column with distinct values has no failed rows.
    """
    table = make_table([(1,), (2,), (3,)], "id INT")

    assert run_check(DuplicateCheck, table, "id").is_passed


# ----------------------------------------------------------------- range_check


@pytest.mark.parametrize(
    "bounds",
    [
        pytest.param({"from_inc": "0", "to_exc": "100"}, id="strings_as_validated"),
        pytest.param({"from_inc": 0, "to_exc": 100}, id="numbers"),
    ],
)
def test_range_check_includes_the_lower_and_excludes_the_upper_bound(
    bounds: dict[str, Any],
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
) -> None:
    """
    from_inc is inside the range, to_exc is outside it.
    """
    table = make_table([(0,), (50,), (99,), (100,), (-1,)], "amount INT")

    result = run_check(RangeCheck, table, "amount", check_range=bounds)

    assert _counts(result) == (5, 3, 2)


def test_range_check_applies_the_timestamp_format(
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
) -> None:
    """
    With spark_timestamp_format, values and bounds are compared as timestamps.
    """
    table = make_table([("15/07/2026",), ("20/07/2026",), ("05/08/2026",)], "day STRING")

    result = run_check(
        RangeCheck,
        table,
        "day",
        check_range={"from_inc": "01/07/2026", "to_exc": "01/08/2026"},
        spark_timestamp_format="dd/MM/yyyy",
    )

    assert _counts(result) == (3, 2, 1)


def test_range_check_uses_its_own_timestamp_format_when_not_first(
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
) -> None:
    """
    A range_check placed after another check in the same group should still use
    its own spark_timestamp_format.
    """
    table = make_table([("15/07/2026",), ("20/07/2026",), ("05/08/2026",)], "day STRING")

    result = run_check(
        RangeCheck,
        table,
        "day",
        check_range={"from_inc": "01/07/2026", "to_exc": "01/08/2026"},
        spark_timestamp_format="dd/MM/yyyy",
        other_checks_first=[CheckDC(name="null_check")],
    )

    assert _counts(result) == (3, 2, 1), (
        f"range_check after null_check got {_counts(result)}: it compared the values "
        "as plain strings, without its dd/MM/yyyy format"
    )


@pytest.mark.parametrize(
    "bounds",
    [
        pytest.param({"from_inc": 0, "to_exc": "100"}, id="mixed_types"),
        pytest.param({"from_inc": 0}, id="missing_upper"),
    ],
)
def test_range_check_rejects_incomplete_or_mixed_bounds(
    bounds: dict[str, Any],
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
) -> None:
    """
    Without a timestamp format, both bounds are required and must have the same type.
    """
    table = make_table([(1,)], "amount INT")

    with pytest.raises(DataQualityError) as exc_info:
        run_check(RangeCheck, table, "amount", check_range=bounds)

    assert exc_info.value.error is DataQualityErrors.INVALID_CHECK_CONFIGURATION


# ---------------------------------------------------------------- custom_check


def test_custom_check_compares_the_failing_query_with_the_full_query(
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
    database: str,
) -> None:
    """
    total_rows comes from sql_query_full_dataset, failed_rows from sql_query_fail_dataset.
    """
    table = make_table([(1, 10), (2, -5), (3, 7), (4, -1)], "id INT, amount INT")

    result = run_check(
        CustomCheck,
        table,
        "amount",
        sql_query_full_dataset=f"SELECT * FROM {database}.{table}",
        sql_query_fail_dataset=f"SELECT * FROM {database}.{table} WHERE amount < 0",
        threshold=0.5,
    )

    assert (_counts(result), result.is_passed) == ((4, 2, 2), True)


@pytest.mark.parametrize(
    "queries",
    [
        pytest.param({"sql_query_full_dataset": "SELECT FROM nowhere"}, id="bad_sql"),
        pytest.param({"sql_query_full_dataset": None}, id="missing_query"),
    ],
)
def test_custom_check_reports_query_problems(
    queries: dict[str, Any],
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
    database: str,
) -> None:
    """
    A query that is missing or does not run should raise SQL_QUERY_ERROR.
    """
    table = make_table([(1,)], "id INT")
    arguments = {"sql_query_fail_dataset": f"SELECT * FROM {database}.{table}", **queries}

    with pytest.raises(DataQualityError) as exc_info:
        run_check(CustomCheck, table, "id", **arguments)

    assert exc_info.value.error is DataQualityErrors.SQL_QUERY_ERROR


# ------------------------------------------------------------- shared behaviour


@pytest.mark.parametrize("check_cls", COLUMN_CHECKS, ids=lambda cls: cls.__name__)
def test_missing_column_is_reported(
    check_cls: type,
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
) -> None:
    """
    Checking a column the table does not have should raise COLUMN_NOT_FOUND.
    """
    table = make_table([(1,)], "id INT")

    with pytest.raises(DataQualityError) as exc_info:
        run_check(check_cls, table, "no_such_column", check_range={"from_inc": 0, "to_exc": 1})

    assert exc_info.value.error is DataQualityErrors.COLUMN_NOT_FOUND


@pytest.mark.parametrize("check_cls", COLUMN_CHECKS, ids=lambda cls: cls.__name__)
def test_missing_table_is_reported(
    check_cls: type,
    run_check: Callable[..., Any],
) -> None:
    """
    Checking a table that does not exist should raise TABLE_NOT_FOUND.
    """
    with pytest.raises(DataQualityError) as exc_info:
        run_check(check_cls, "no_such_table", "id", check_range={"from_inc": 0, "to_exc": 1})

    assert exc_info.value.error is DataQualityErrors.TABLE_NOT_FOUND


@pytest.mark.parametrize("check_cls", COLUMN_CHECKS, ids=lambda cls: cls.__name__)
def test_empty_table_passes(
    check_cls: type,
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
) -> None:
    """
    No rows means nothing failed.
    """
    table = make_table([], "id INT")

    result = run_check(check_cls, table, "id", check_range={"from_inc": 0, "to_exc": 1})

    assert (_counts(result), result.is_passed) == ((0, 0, 0), True)


@pytest.mark.parametrize(
    ("nulls", "threshold", "passed"),
    [
        pytest.param(0, None, True, id="none_failed_no_threshold"),
        pytest.param(1, None, False, id="one_failed_no_threshold"),
        pytest.param(1, 0, False, id="one_failed_threshold_zero"),
        pytest.param(1, 0.1, True, id="at_threshold"),
        pytest.param(2, 0.1, False, id="above_threshold"),
        pytest.param(3, 0.3, True, id="at_threshold_0_3"),
        pytest.param(5, 0.49, False, id="just_above"),
    ],
)
def test_threshold_is_the_largest_allowed_failure_share(
    nulls: int,
    threshold: float | None,
    passed: bool,
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
) -> None:
    """
    A check passes while failed rows are at most threshold x total rows (out of 10 here).
    """
    rows = [(index, None if index < nulls else "x") for index in range(10)]
    table = make_table(rows, "id INT, name STRING")

    result = run_check(NullCheck, table, "name", threshold=threshold)

    assert result.failed_rows == nulls
    assert result.threshold_pct == pytest.approx((threshold or 0) * 100)
    assert result.is_passed is passed


@pytest.mark.parametrize("environment", ["local", "prod"])
def test_table_is_found_in_every_environment(
    environment: str,
    make_table: Callable[..., str],
    run_check: Callable[..., Any],
    make_hf_dir: Callable[..., Any],
    configure: Callable[..., Any],
) -> None:
    """
    The table lookup tries different name forms per environment; both should find it.
    """
    table = make_table([(1,)], "id INT")
    context = configure(make_hf_dir({}, environment=environment))

    result = run_check(NullCheck, table, "id", on_context=context)

    assert result.total_rows == 1
