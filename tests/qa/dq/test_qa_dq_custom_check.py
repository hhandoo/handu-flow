"""custom_check (sql_query_full_dataset / sql_query_fail_dataset) against a Python oracle.

Contract:
- README.md "Data quality checks": custom_check fails a row when "your SQL returns it";
  parameters sql_query_full_dataset, sql_query_fail_dataset, threshold (optional).
  "threshold is the fraction of failing rows tolerated ...; without one, any failing row
  fails the check. A failed PRE_LOAD check stops the run before any load."
- docs/ERROR_CODES.md HF-DATA-QUALITY-012 SQL_QUERY_ERROR "Failed to execute the SQL query
  for the data quality check."; HF-DATA-QUALITY-013 CHECK_EXECUTION_FAILED.
- docs/API_REFERENCE.md: DataQualityError is raised for "check configuration problems".
"""

from __future__ import annotations

import pytest
from hf_qa_dq_support import (
    DQProject,
    assert_result,
    by_group,
    capture,
    check,
    group,
    table_exists,
    tables_in,
)
from hf_qa_helpers import (
    World,
    assert_same_rows,
    business_columns,
    feed_yaml,
    latest_version,
    snapshot,
    table_property,
    table_rows,
)

from handuflow.data_quality import DataQualityError
from handuflow.orchestrator.run_result import RunStage

SCHEMA = "id INT, region STRING, amount INT, code STRING"
ROWS = [
    (1, "eu", 10, "1"),
    (2, "eu", -5, "2"),
    (3, "us", 7, "3"),
    (4, "eu", -1, "4"),
    (5, "us", -9, "5"),
    (6, "eu", 3, "6"),
    (7, "eu", 0, "7"),
    (8, "us", 2, "8"),
]


def _custom(full: str, fail: str, **params: object) -> dict:
    return check("custom_check", sql_query_full_dataset=full, sql_query_fail_dataset=fail, **params)


def _feed(world: World, groups: list[dict]) -> dict:
    return feed_yaml(
        "dq_custom", "FULL_LOAD", (world.source_db, "src"), (world.target_db, "tgt"), checks=groups
    )


def test_custom_check_counts_total_from_full_query_and_failures_from_fail_query(
    world: World, project: DQProject
) -> None:
    """README: custom_check fails a row when "your SQL returns it"; total rows come from
    sql_query_full_dataset (the rows the check is about), failing rows from
    sql_query_fail_dataset; threshold is the tolerated fraction.

    eu rows: 5, of which 2 negative (40%): passes with threshold 0.4 (equal), fails with
    0.39 and without a threshold.
    """
    world.create_source(SCHEMA, ROWS)
    src = world.src()
    full = f"SELECT * FROM {src} WHERE region = 'eu'"
    fail = f"SELECT * FROM {src} WHERE region = 'eu' AND amount < 0"
    project.add_feed(
        "f.yml",
        _feed(
            world,
            [
                group("c_eq", "amount", [_custom(full, fail, threshold=0.4)]),
                group("c_below", "amount", [_custom(full, fail, threshold=0.39)]),
                group("c_none", "amount", [_custom(full, fail)]),
            ],
        ),
    )

    results = by_group(project.run_checks(world.spark))

    rows = snapshot(world.spark, src)
    total = sum(1 for r in rows if r["region"] == "eu")
    failed = sum(1 for r in rows if r["region"] == "eu" and r["amount"] < 0)
    assert (total, failed) == (5, 2)  # oracle sanity
    assert_result(results["c_eq"], total=total, failed=failed, threshold=0.4)
    assert_result(results["c_below"], total=total, failed=failed, threshold=0.39)
    assert_result(results["c_none"], total=total, failed=failed, check_name="custom_check")


def test_custom_check_fails_when_the_full_query_returns_no_rows_but_the_fail_query_does(
    world: World, project: DQProject
) -> None:
    """Regression for QA defect C15 (fixed). README: custom_check fails a row when "your SQL returns it";
    "without [a threshold], any failing row fails the check".

    sql_query_full_dataset selects today's partition, which is empty (late upstream
    job); sql_query_fail_dataset returns the 3 negative-amount rows. Three failing rows
    exist, so the check must fail and report them.
    """
    world.create_source(SCHEMA, ROWS)
    src = world.src()
    full = f"SELECT * FROM {src} WHERE region = 'apac'"
    fail = f"SELECT * FROM {src} WHERE amount < 0"
    project.add_feed(
        "f.yml", _feed(world, [group("c_empty_full", "amount", [_custom(full, fail)])])
    )

    result = by_group(project.run_checks(world.spark))["c_empty_full"]

    rows = snapshot(world.spark, src)
    failed = sum(1 for r in rows if r["amount"] < 0)
    assert failed == 3  # oracle sanity
    assert (result.failed_rows, result.is_passed) == (failed, False), result


def test_custom_check_with_empty_full_query_does_not_let_the_load_run(
    world: World, project: DQProject
) -> None:
    """Regression for QA defect C15 (fixed). README: "A failed PRE_LOAD check stops the run before any load";
    ARCHITECTURE.md step 3: "Any failed check -> RunResult(success=False,
    stage=PRE_LOAD_CHECKS)".

    Same data as above through Orchestrator.run(): the run must stop at PRE_LOAD_CHECKS
    and the target must not be created.
    """
    world.create_source(SCHEMA, ROWS)
    src = world.src()
    full = f"SELECT * FROM {src} WHERE region = 'apac'"
    fail = f"SELECT * FROM {src} WHERE amount < 0"
    project.add_feed("f.yml", _feed(world, [group("c_gate", "amount", [_custom(full, fail)])]))

    result = project.run(world.spark)

    assert (result.success, result.stage) == (False, RunStage.PRE_LOAD_CHECKS), result
    assert not table_exists(world.spark, world.tgt()), "the load ran after a failing check"


def test_custom_check_with_both_queries_empty_passes(world: World, project: DQProject) -> None:
    """README: "without [a threshold], any failing row fails the check": no failing row,
    no failure. An empty full dataset with an empty fail dataset passes with zero counts.
    QA-REFUTES C21 for custom_check (behaviour follows the documented rule; that an empty
    dataset passes is not stated explicitly in the docs)."""
    world.create_source(SCHEMA, ROWS)
    src = world.src()
    empty = f"SELECT * FROM {src} WHERE region = 'apac'"
    project.add_feed("f.yml", _feed(world, [group("c_both", "amount", [_custom(empty, empty)])]))

    result = by_group(project.run_checks(world.spark))["c_both"]

    assert (result.total_rows, result.failed_rows, result.passed_rows) == (0, 0, 0)
    assert result.is_passed is True


def test_custom_check_counts_stay_consistent_when_failures_exceed_the_full_dataset(
    world: World, project: DQProject
) -> None:
    """Regression for QA defect NEW-dq-2 (fixed). Invariant, not stated in docs: a CheckResult's counts describe
    rows, so passed_rows is never negative and pass_pct/fail_pct stay within 0..100.

    sql_query_full_dataset returns the 2 positive 'us' rows, sql_query_fail_dataset the 3
    negative rows of any region (not a subset). The check must fail (it does) and must
    not report passed_rows = -1 / pass_pct = -50%.
    """
    world.create_source(SCHEMA, ROWS)
    src = world.src()
    full = f"SELECT * FROM {src} WHERE region = 'us' AND amount > 0"
    fail = f"SELECT * FROM {src} WHERE amount < 0"
    project.add_feed("f.yml", _feed(world, [group("c_superset", "amount", [_custom(full, fail)])]))

    result = by_group(project.run_checks(world.spark))["c_superset"]

    rows = snapshot(world.spark, src)
    assert sum(1 for r in rows if r["region"] == "us" and r["amount"] > 0) == 2  # oracle
    assert result.is_passed is False, result
    assert result.passed_rows >= 0, result
    assert 0.0 <= result.pass_pct <= 100.0 and 0.0 <= result.fail_pct <= 100.0, result


_BROKEN = {
    "syntax": "SELEC * FROM {src}",
    "missing_table": "SELECT * FROM {src}_does_not_exist",
    "missing_column": "SELECT * FROM {src} WHERE no_such_column > 0",
}


@pytest.mark.parametrize("which", ["full", "fail"])
@pytest.mark.parametrize("problem", sorted(_BROKEN))
def test_custom_check_sql_that_cannot_be_analysed_raises_sql_query_error(
    which: str, problem: str, world: World, project: DQProject
) -> None:
    """ERROR_CODES.md HF-DATA-QUALITY-012 SQL_QUERY_ERROR "Failed to execute the SQL query
    for the data quality check"; API_REFERENCE: DataQualityError for check configuration
    problems. A query that does not parse, or references a missing table or column, in
    either query, raises SQL_QUERY_ERROR from DataQualityManager.run."""
    world.create_source(SCHEMA, ROWS)
    src = world.src()
    good = f"SELECT * FROM {src}"
    bad = _BROKEN[problem].format(src=src)
    full, fail = (bad, good) if which == "full" else (good, bad)
    project.add_feed("f.yml", _feed(world, [group("c_bad", "amount", [_custom(full, fail)])]))

    outcome = capture(lambda: project.run_checks(world.spark))

    assert isinstance(outcome.error, DataQualityError), outcome.describe()
    assert outcome.error.code == "HF-DATA-QUALITY-012", outcome.error.code


def test_custom_check_sql_error_stops_the_orchestrator_before_any_table_changes(
    world: World, project: DQProject
) -> None:
    """API_REFERENCE: DataQualityError for check configuration problems; README "A failed
    PRE_LOAD check stops the run before any load". A PRE_LOAD custom_check referencing a
    missing table makes Orchestrator.run() raise DataQualityError (HF-DATA-QUALITY-012)
    and no target or staging table is created."""
    world.create_source(SCHEMA, ROWS)
    src = world.src()
    bad = f"SELECT * FROM {src}_does_not_exist"
    project.add_feed(
        "f.yml", _feed(world, [group("c_bad", "amount", [_custom(f"SELECT * FROM {src}", bad)])])
    )
    before = snapshot(world.spark, src)

    outcome = capture(lambda: project.run(world.spark))

    assert isinstance(outcome.error, DataQualityError), outcome.describe()
    assert outcome.error.code == "HF-DATA-QUALITY-012"
    assert tables_in(world.spark, world.target_db) == []
    assert tables_in(world.spark, world.staging_db) == []
    assert snapshot(world.spark, src) == before


def test_custom_check_query_failing_at_execution_raises_a_data_quality_error(
    world: World, project: DQProject
) -> None:
    """Regression for QA defect NEW-dq-3 (fixed). ERROR_CODES.md HF-DATA-QUALITY-012 SQL_QUERY_ERROR "Failed to
    execute the SQL query for the data quality check" (or -013 CHECK_EXECUTION_FAILED);
    API_REFERENCE: check problems are DataQualityError.

    The fail query analyses fine but fails while it runs (ANSI cast of a non-numeric
    code). The caller must get a handu-flow DataQualityError, not a raw Spark
    NumberFormatException that escapes DataQualityManager.run().
    """
    world.create_source(SCHEMA, [*ROWS, (9, "eu", 1, "x9")])
    src = world.src()
    full = f"SELECT * FROM {src}"
    fail = f"SELECT * FROM {src} WHERE CAST(code AS INT) > 5"
    project.add_feed("f.yml", _feed(world, [group("c_runtime", "code", [_custom(full, fail)])]))

    outcome = capture(lambda: project.run_checks(world.spark))

    assert isinstance(outcome.error, DataQualityError), outcome.describe()[:400]
    assert outcome.error.code in {"HF-DATA-QUALITY-012", "HF-DATA-QUALITY-013"}


def test_post_load_custom_check_sql_error_is_raised_after_the_load_was_committed(
    world: World, project: DQProject
) -> None:
    """README: "A failed POST_LOAD check fails the run after the loads" (loads are not
    undone); API_REFERENCE: DataQualityError for check configuration problems. A POST_LOAD
    custom_check whose SQL references a missing table: Orchestrator.run() raises
    DataQualityError HF-DATA-QUALITY-012 (no RunResult), and the FULL_LOAD that ran
    before it stays committed: the target equals the source snapshot it pinned.
    Behaviour pinned, docs silent on errors in POST_LOAD checks."""
    world.create_source(SCHEMA, ROWS)
    src = world.src()
    bad = f"SELECT * FROM {src}_does_not_exist"
    groups = [
        group("c_post", "amount", [_custom(f"SELECT * FROM {src}", bad)], run_type="POST_LOAD")
    ]
    project.add_feed("f.yml", _feed(world, groups))
    version = latest_version(world.spark, src)

    outcome = capture(lambda: project.run(world.spark))

    assert isinstance(outcome.error, DataQualityError), outcome.describe()
    assert outcome.error.code == "HF-DATA-QUALITY-012"
    target = table_rows(world.spark, world.tgt())
    assert_same_rows(snapshot(world.spark, src, version), target, business_columns(target[0]))
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(version)
