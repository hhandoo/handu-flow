"""range_check against a plain-Python oracle: numbers, strings, dates and timestamps.

Contract:
- README.md "Data quality checks": range_check fails a row when "the value is outside
  [from_inc, to_exc)" (from_inc inclusive, to_exc exclusive); parameters `range`,
  `threshold` (optional).
- docs/CONFIGURATION.md "data_quality_checks": range_check takes "`range` with `from_inc`,
  `to_exc` and, for timestamps, `spark_timestamp_format`".
- docs/ERROR_CODES.md HF-VALIDATION-091: "range.spark_timestamp_format is mandatory when
  range values are dates or timestamps" (so a DATE/TIMESTAMP column can only be checked
  against ISO date bounds *with* a format).

Temporal rows are inserted with SQL literals and the oracle parses the same literal
strings in Python, so session time zones cannot move a value across a bound.
"""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pytest
from hf_qa_dq_support import (
    DQProject,
    as_datetime,
    assert_result,
    by_group,
    capture,
    check,
    dec,
    failing_range,
    group,
    outside,
    table_exists,
)
from hf_qa_helpers import World, feed_yaml, snapshot

from handuflow.orchestrator.run_result import RunStage
from handuflow.platform.exceptions.base import HanduflowError


def _feed(world: World, groups: list[dict]) -> dict:
    return feed_yaml(
        "dq_range", "FULL_LOAD", (world.source_db, "src"), (world.target_db, "tgt"), checks=groups
    )


def _rng(low: object, high: object, fmt: str | None = None, **params: object) -> dict:
    bounds: dict[str, object] = {"from_inc": low, "to_exc": high}
    if fmt is not None:
        bounds["spark_timestamp_format"] = fmt
    return check("range_check", range=bounds, **params)


def _insert_sql(world: World, values_sql: list[str]) -> None:
    world.sql(f"INSERT INTO {world.src()} VALUES " + ", ".join(values_sql))


# ------------------------------------------------------------------------------ numbers


def test_range_check_numeric_bounds_null_nan_and_infinity(world: World, project: DQProject) -> None:
    """README: fails a row when the value is outside [from_inc, to_exc).

    from_inc itself is inside, to_exc itself is outside; -0.0 equals 0.0 (inside); NaN and
    +-Infinity are values outside any finite range (Spark SQL "NaN Semantics": NaN is
    greater than every number, so NaN >= 0 but not < 10). NULL is no value, so it is not
    outside the range (left to null_check; invariant, not stated in docs).
    QA-REFUTES C22 (range_check NULL/NaN part).
    """
    schema = "id INT, d DOUBLE, n INT"
    rows = [
        (1, 0.0, 0),
        (2, -0.0, -1),
        (3, 9.999, 99),
        (4, 10.0, 100),
        (5, -0.001, None),
        (6, float("nan"), 50),
        (7, float("inf"), 1),
        (8, float("-inf"), 101),
        (9, None, 7),
        (10, 5.5, -100),
    ]
    world.create_source(schema, rows)
    project.add_feed(
        "f.yml",
        _feed(
            world,
            [
                group("rng_d", "d", [_rng(0.0, 10.0)]),
                group("rng_n", "n", [_rng(0, 100, threshold=0.4)]),
            ],
        ),
    )

    results = by_group(project.run_checks(world.spark))

    source = snapshot(world.spark, world.src())
    failed_d = failing_range([r["d"] for r in source], 0.0, 10.0)
    failed_n = failing_range([r["n"] for r in source], 0, 100)
    assert (failed_d, failed_n) == (5, 4)  # oracle sanity
    assert_result(results["rng_d"], total=10, failed=failed_d, check_name="range_check")
    assert_result(results["rng_n"], total=10, failed=failed_n, threshold=0.4)


def test_range_check_decimal_column_with_decimal_bounds(world: World, project: DQProject) -> None:
    """README: fails a row when the value is outside [from_inc, to_exc).

    A DECIMAL(10,2) money column with bounds 0.1 / 100.0 as written in YAML: 0.10 is
    inside (inclusive), 0.09 and 100.00 are outside.
    """
    schema = "id INT, amount DECIMAL(10,2)"
    world.create_source(schema)
    _insert_sql(world, ["(1, 0.10)", "(2, 0.09)", "(3, 99.99)", "(4, 100.00)", "(5, NULL)"])
    project.add_feed("f.yml", _feed(world, [group("rng_amt", "amount", [_rng(0.1, 100.0)])]))

    results = by_group(project.run_checks(world.spark))

    source = snapshot(world.spark, world.src())
    expected = failing_range([r["amount"] for r in source], dec(0.1), dec(100.0))
    assert expected == 2  # oracle sanity
    assert_result(results["rng_amt"], total=5, failed=expected)


def test_range_check_high_precision_decimal_is_not_compared_as_double(
    world: World, project: DQProject
) -> None:
    """Regression for QA defect NEW-dq-4 (fixed). README: range_check fails a row when the value is outside
    [from_inc, to_exc).

    DECIMAL(38,18) 0.099999999999999999 is below from_inc 0.1 (whether 0.1 is read as the
    decimal the author wrote or as the nearest binary double, 0.1000000000000000055...),
    so it must fail; 0.999999999999999999 is below to_exc 1.0, so it must pass. Comparing
    the column as DOUBLE rounds both values onto the bounds and inverts both decisions.
    """
    schema = "id INT, lo DECIMAL(38,18), hi DECIMAL(38,18)"
    world.create_source(schema)
    _insert_sql(
        world,
        [
            "(1, CAST('0.099999999999999999' AS DECIMAL(38,18)), "
            "CAST('0.999999999999999999' AS DECIMAL(38,18)))",
            "(2, CAST('0.5' AS DECIMAL(38,18)), CAST('0.5' AS DECIMAL(38,18)))",
        ],
    )
    project.add_feed(
        "f.yml",
        _feed(
            world,
            [group("rng_lo", "lo", [_rng(0.1, 1.0)]), group("rng_hi", "hi", [_rng(0.1, 1.0)])],
        ),
    )

    results = by_group(project.run_checks(world.spark))

    source = snapshot(world.spark, world.src())
    assert {r["lo"] for r in source} == {Decimal("0.099999999999999999"), Decimal("0.5")}
    expected_lo = failing_range([r["lo"] for r in source], dec(0.1), dec(1.0))
    expected_hi = failing_range([r["hi"] for r in source], dec(0.1), dec(1.0))
    assert (expected_lo, expected_hi) == (1, 0)  # oracle sanity
    got = {name: (results[name].failed_rows, results[name].is_passed) for name in results}
    assert got == {"rng_lo": (1, False), "rng_hi": (0, True)}, (
        f"{got}: 0.099999999999999999 must fail [0.1, 1.0), 0.999999999999999999 must pass"
    )


def test_range_check_numeric_bounds_on_text_values_report_failing_rows(
    world: World, project: DQProject
) -> None:
    """Regression for QA defect NEW-dq-1 (fixed). README: range_check fails a row when "the value is outside
    [from_inc, to_exc)"; API_REFERENCE: "Validation and data quality failures are returned
    as RunResult(success=False, ...)", DataQualityError covers check problems.

    A STRING column checked against numeric bounds (validation accepts it) that holds a
    non-numeric value: that value is not inside [0, 10), so it must be a failing row (as
    range_check already does for unparsable timestamps), or the check must report a
    handu-flow DataQualityError. A raw Spark cast exception must not escape.
    """
    schema = "id INT, code STRING"
    world.create_source(schema, [(1, "5"), (2, "abc"), (3, "50"), (4, None)])
    project.add_feed("f.yml", _feed(world, [group("rng_code", "code", [_rng(0, 10)])]))

    outcome = capture(lambda: project.run_checks(world.spark))

    assert outcome.error is None or isinstance(outcome.error, HanduflowError), (
        f"range_check {outcome.describe()[:400]}"
    )
    if outcome.error is None:
        assert_result(by_group(outcome.value)["rng_code"], total=4, failed=2)


def test_range_check_string_bounds_compare_lexicographically(
    world: World, project: DQProject
) -> None:
    """README: outside [from_inc, to_exc); string bounds that are not dates compare as
    strings (code point order, case-sensitive; '' sorts first; NULL is not counted).
    """
    schema = "id INT, s STRING"
    values = ["a", "b", "ba", "l", "lz", "m", "M", "\u00e9", "", None, "b "]
    world.create_source(schema, list(enumerate(values)))
    project.add_feed("f.yml", _feed(world, [group("rng_s", "s", [_rng("b", "m")])]))

    results = by_group(project.run_checks(world.spark))

    source = snapshot(world.spark, world.src())
    expected = failing_range([r["s"] for r in source], "b", "m")
    assert expected == 5  # oracle sanity: a, m, M, e-acute, ''
    assert_result(results["rng_s"], total=len(values), failed=expected)


# ------------------------------------------------------------------------------ text timestamps


def test_range_check_text_timestamps_with_format_bounds_and_bad_values(
    world: World, project: DQProject
) -> None:
    """README/CONFIGURATION: range with from_inc, to_exc and spark_timestamp_format.

    from_inc is inside, to_exc is outside, NULL is not counted, and a value that does not
    match the format cannot be inside the range, so it fails (invariant, not stated in
    docs; range_check.py documents "bad data is reported as failed rows").
    """
    fmt, py_fmt = "yyyy-MM-dd HH:mm:ss", "%Y-%m-%d %H:%M:%S"
    low, high = "2026-07-01 00:00:00", "2026-08-01 00:00:00"
    values = [
        "2026-07-01 00:00:00",
        "2026-07-31 23:59:59",
        "2026-08-01 00:00:00",
        "2026-06-30 23:59:59",
        "2026-07-15 12:00:00",
        "not a time",
        None,
    ]
    world.create_source("id INT, t STRING", list(enumerate(values)))
    project.add_feed("f.yml", _feed(world, [group("rng_t", "t", [_rng(low, high, fmt)])]))

    results = by_group(project.run_checks(world.spark))

    def parse(text: str) -> dt.datetime | None:
        try:
            return dt.datetime.strptime(text, py_fmt)
        except ValueError:
            return None

    lo, hi = parse(low), parse(high)
    source = snapshot(world.spark, world.src())
    expected = sum(
        1
        for r in source
        if r["t"] is not None and (parse(r["t"]) is None or outside(parse(r["t"]), lo, hi))
    )
    assert expected == 3  # oracle sanity
    assert_result(results["rng_t"], total=len(values), failed=expected)


# ------------------------------------------------------------------------------ native temporal

_TS_VALUES = [
    "2026-05-03 10:11:12.5",
    "2026-06-01 00:00:00",
    "2026-01-01 00:00:00",
    "2027-01-01 00:00:00",
    "2025-12-31 23:59:59.999999",
]


def _native_rows(world: World, sql_type: str, literals: list[str]) -> None:
    world.create_source(f"id INT, v {sql_type}")
    rows = [f"({i}, {sql_type} '{text}')" for i, text in enumerate(literals)]
    _insert_sql(world, [*rows, f"({len(literals)}, NULL)"])


def _oracle_native(world: World, low: str, high: str) -> int:
    lo, hi = dt.datetime.fromisoformat(low), dt.datetime.fromisoformat(high)
    rows = snapshot(world.spark, world.src())
    return sum(1 for r in rows if r["v"] is not None and outside(as_datetime(r["v"]), lo, hi))


def _expected_from_literals(literals: list[str], low: str, high: str) -> int:
    lo, hi = dt.datetime.fromisoformat(low), dt.datetime.fromisoformat(high)
    return sum(1 for text in literals if outside(as_datetime(_parse_literal(text)), lo, hi))


def _parse_literal(text: str) -> dt.date | dt.datetime:
    return dt.datetime.fromisoformat(text) if " " in text else dt.date.fromisoformat(text)


def test_range_check_native_timestamp_column_with_date_format(
    world: World, project: DQProject
) -> None:
    """Regression for QA defect C20 (fixed). CONFIGURATION.md: range_check takes "from_inc, to_exc and, for
    timestamps, spark_timestamp_format"; README: fails rows outside [from_inc, to_exc).

    A TIMESTAMP column with bounds '2026-01-01' / '2027-01-01' and format 'yyyy-MM-dd'
    (validation forces the format for ISO bounds): only 2027-01-01 00:00 and
    2025-12-31 23:59:59.999999 are outside. Parsing cast(ts AS STRING) with the date-only
    format makes every non-NULL row fail.
    """
    _native_rows(world, "TIMESTAMP", _TS_VALUES)
    project.add_feed(
        "f.yml",
        _feed(world, [group("rng_ts", "v", [_rng("2026-01-01", "2027-01-01", "yyyy-MM-dd")])]),
    )

    results = by_group(project.run_checks(world.spark))

    expected = _expected_from_literals(_TS_VALUES, "2026-01-01", "2027-01-01")
    assert expected == 2 == _oracle_native(world, "2026-01-01", "2027-01-01")  # oracle sanity
    assert_result(results["rng_ts"], total=len(_TS_VALUES) + 1, failed=expected)


def test_range_check_native_timestamp_ntz_column_with_date_format(
    world: World, project: DQProject
) -> None:
    """Regression for QA defect C20 (fixed). Same contract as the TIMESTAMP case, for TIMESTAMP_NTZ (a documented
    enforce_schema type, CONFIGURATION.md feed_specs)."""
    _native_rows(world, "TIMESTAMP_NTZ", _TS_VALUES)
    project.add_feed(
        "f.yml",
        _feed(world, [group("rng_ntz", "v", [_rng("2026-01-01", "2027-01-01", "yyyy-MM-dd")])]),
    )

    results = by_group(project.run_checks(world.spark))

    expected = _expected_from_literals(_TS_VALUES, "2026-01-01", "2027-01-01")
    assert_result(results["rng_ntz"], total=len(_TS_VALUES) + 1, failed=expected)


def test_range_check_native_timestamp_fractional_seconds_with_datetime_format(
    world: World, project: DQProject
) -> None:
    """Regression for QA defect C20 (fixed). README: outside [from_inc, to_exc) fails; nothing else does.

    TIMESTAMP values with fractional seconds, bounds '2026-01-01 00:00:00' /
    '2027-01-01 00:00:00', format 'yyyy-MM-dd HH:mm:ss': every value is inside the year,
    so no row may fail. The text form of 10:11:12.5 does not match the format.
    """
    literals = ["2026-05-03 10:11:12.5", "2026-05-03 10:11:12.000001", "2026-05-03 10:11:12"]
    _native_rows(world, "TIMESTAMP", literals)
    low, high = "2026-01-01 00:00:00", "2027-01-01 00:00:00"
    project.add_feed(
        "f.yml", _feed(world, [group("rng_frac", "v", [_rng(low, high, "yyyy-MM-dd HH:mm:ss")])])
    )

    results = by_group(project.run_checks(world.spark))

    expected = _expected_from_literals(literals, low, high)
    assert expected == 0  # oracle sanity
    assert_result(results["rng_frac"], total=len(literals) + 1, failed=expected)


def test_range_check_native_date_column_with_date_format(world: World, project: DQProject) -> None:
    """README/CONFIGURATION range_check on a DATE column with 'yyyy-MM-dd' bounds and
    format: 2026-01-01 inside (inclusive), 2027-01-01 outside (exclusive), NULL not
    counted. QA-REFUTES C20 for this sub-case (DATE text form matches 'yyyy-MM-dd')."""
    literals = ["2026-01-01", "2026-12-31", "2027-01-01", "2025-12-31", "2026-06-15"]
    _native_rows(world, "DATE", literals)
    project.add_feed(
        "f.yml",
        _feed(world, [group("rng_date", "v", [_rng("2026-01-01", "2027-01-01", "yyyy-MM-dd")])]),
    )

    results = by_group(project.run_checks(world.spark))

    expected = _expected_from_literals(literals, "2026-01-01", "2027-01-01")
    assert expected == 2 == _oracle_native(world, "2026-01-01", "2027-01-01")  # oracle sanity
    assert_result(results["rng_date"], total=len(literals) + 1, failed=expected)


def test_range_check_native_date_column_with_datetime_format(
    world: World, project: DQProject
) -> None:
    """Regression for QA defect C20 (fixed). README: only values outside [from_inc, to_exc) fail.

    DATE values 2026-01-01 and 2026-05-03 are inside ['2026-01-01 00:00:00',
    '2027-01-01 00:00:00') (a date is its midnight); with format 'yyyy-MM-dd HH:mm:ss'
    the date's text form does not parse and every row fails.
    """
    literals = ["2026-01-01", "2026-05-03"]
    _native_rows(world, "DATE", literals)
    low, high = "2026-01-01 00:00:00", "2027-01-01 00:00:00"
    project.add_feed(
        "f.yml", _feed(world, [group("rng_dt", "v", [_rng(low, high, "yyyy-MM-dd HH:mm:ss")])])
    )

    results = by_group(project.run_checks(world.spark))

    expected = _expected_from_literals(literals, low, high)
    assert expected == 0  # oracle sanity
    assert_result(results["rng_dt"], total=len(literals) + 1, failed=expected)


@pytest.mark.parametrize("sql_type", ["TIMESTAMP", "DATE"])
def test_range_check_iso_bounds_without_a_format_are_rejected_by_validation(
    sql_type: str, world: World, project: DQProject
) -> None:
    """ERROR_CODES.md HF-VALIDATION-091 "range.spark_timestamp_format is mandatory when
    range values are dates or timestamps"; CONFIGURATION.md: a violation stops the run
    with stage VALIDATION. Nothing is read or created."""
    _native_rows(world, sql_type, ["2026-05-03"] if sql_type == "DATE" else _TS_VALUES[:1])
    project.add_feed(
        "f.yml", _feed(world, [group("rng_nofmt", "v", [_rng("2026-01-01", "2027-01-01")])])
    )

    result = project.run(world.spark)

    assert (result.success, result.stage) == (False, RunStage.VALIDATION), result
    assert not table_exists(world.spark, world.tgt())


def test_range_check_native_timestamp_without_a_format_compares_natively_via_the_api(
    world: World, project: DQProject
) -> None:
    """Evidence for C20 (passes): API_REFERENCE documents DataQualityManager(context).run
    on its own. Without spark_timestamp_format (validation not run), ISO bounds are
    compared with the TIMESTAMP values directly and give the oracle's answer - so the
    false failures of the C20 tests come only from parsing cast(column AS STRING) with the
    format that validation makes mandatory."""
    _native_rows(world, "TIMESTAMP", _TS_VALUES)
    project.add_feed(
        "f.yml", _feed(world, [group("rng_api", "v", [_rng("2026-01-01", "2027-01-01")])])
    )

    results = by_group(project.run_checks(world.spark, validate=False))

    expected = _expected_from_literals(_TS_VALUES, "2026-01-01", "2027-01-01")
    assert_result(results["rng_api"], total=len(_TS_VALUES) + 1, failed=expected)
