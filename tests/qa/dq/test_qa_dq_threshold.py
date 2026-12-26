"""Threshold arithmetic at the boundary, the documented threshold range, empty datasets.

Contract:
- README.md "Data quality checks": "`threshold` is the fraction of failing rows tolerated
  (for example `0.1` = 10%); without one, any failing row fails the check."
- docs/CONFIGURATION.md: "`threshold` is the tolerated fraction of failing rows (`0.1` =
  10%). Without it, one failing row fails the check."
- docs/ERROR_CODES.md HF-VALIDATION-093 "threshold must be a numeric value",
  HF-VALIDATION-094 "threshold must be greater than or equal to 0 and less than 1".

The oracle (hf_qa_dq_support.expected_pass) decides with exact fractions:
failed / total <= threshold (as written).
"""

from __future__ import annotations

import pytest
from hf_qa_dq_support import (
    DQProject,
    assert_result,
    by_group,
    check,
    expected_pass,
    group,
    table_exists,
    tables_in,
)
from hf_qa_helpers import World, assert_same_rows, business_columns, feed_yaml, snapshot, table_rows

from handuflow.orchestrator.run_result import RunStage

# (total rows) -> list of (failing rows, threshold); every pair is checked in one run.
_CASES: dict[int, list[tuple[int, float | int | None]]] = {
    10: [(0, None), (1, None), (0, 0), (1, 0), (1, 0.0), (1, 0.1), (2, 0.1), (2, 0.2)],
    100: [(6, 0.07), (7, 0.07), (8, 0.07), (29, 0.29), (30, 0.29), (57, 0.57), (58, 0.57)],
    3: [(1, 0.33), (1, 0.34), (2, 0.66), (2, 0.67), (3, 0.999)],
    7: [(2, 0.2857), (2, 0.2858), (1, 0.142857), (1, 0.142858)],
    20: [(19, 0.95), (20, 0.95), (1, 0.05), (2, 0.05)],
    1000: [(1, 0.001), (2, 0.001), (999, 0.999), (1000, 0.999), (123, 0.123), (124, 0.123)],
}


def _feed(world: World, groups: list[dict]) -> dict:
    return feed_yaml(
        "dq_thr", "FULL_LOAD", (world.source_db, "src"), (world.target_db, "tgt"), checks=groups
    )


@pytest.mark.parametrize("total", sorted(_CASES), ids=lambda t: f"total{t}")
def test_threshold_boundaries_follow_exact_fractions(
    total: int, world: World, project: DQProject
) -> None:
    """README/CONFIGURATION: threshold is the tolerated fraction of failing rows; without
    one, any failing row fails. A failing share below or equal to the threshold passes,
    above it fails; threshold 0 tolerates nothing. One column per failing-row count (a
    null_check on column cN with N NULL rows), one group per (N, threshold).
    """
    cases = _CASES[total]
    counts = sorted({failed for failed, _ in cases})
    columns = ", ".join(f"c{n} STRING" for n in counts)
    rows = [tuple([i, *[None if i < n else "x" for n in counts]]) for i in range(total)]
    world.create_source(f"id INT, {columns}", rows)
    groups = []
    for index, (failed, threshold) in enumerate(cases):
        params = {} if threshold is None else {"threshold": threshold}
        groups.append(group(f"g{index}", f"c{failed}", [check("null_check", **params)]))
    project.add_feed("f.yml", _feed(world, groups))

    results = by_group(project.run_checks(world.spark))

    source = snapshot(world.spark, world.src())
    assert len(source) == total
    decisions = []
    for index, (failed, threshold) in enumerate(cases):
        observed_failed = sum(1 for r in source if r[f"c{failed}"] is None)
        assert observed_failed == failed  # oracle sanity
        decisions.append((failed, threshold, expected_pass(failed, total, threshold)))
        assert_result(
            results[f"g{index}"],
            total=total,
            failed=failed,
            threshold=threshold,
            label=f"{failed}/{total} vs threshold {threshold}",
        )
    # The cases straddle every boundary: both outcomes occur for each total.
    assert {passed for _, _, passed in decisions} == {True, False}


def test_threshold_reaches_every_check_type(world: World, project: DQProject) -> None:
    """README: every check takes an optional threshold with the same meaning. Ten rows;
    each check has exactly its tolerated share failing (passes) and a stricter twin
    with a threshold just below it (fails)."""
    schema = "id INT, n STRING, b STRING, d INT, r INT"
    rows = []
    for i in range(10):
        rows.append(
            (
                i,
                None if i < 1 else "x",  # 1 NULL
                "  " if i < 2 else "y",  # 2 blank
                0 if i < 2 else i,  # 2 rows share value 0
                -1 if i < 3 else i,  # 3 outside [0, 100)
            )
        )
    world.create_source(schema, rows)
    plan = [
        ("null", "n", check("null_check", threshold=0.1), 1, 0.1),
        ("null_strict", "n", check("null_check", threshold=0.09), 1, 0.09),
        ("blank", "b", check("not_blank_check", threshold=0.2), 2, 0.2),
        ("blank_strict", "b", check("not_blank_check", threshold=0.19), 2, 0.19),
        ("dup", "d", check("duplicate_check", threshold=0.2), 2, 0.2),
        ("dup_strict", "d", check("duplicate_check", threshold=0.19), 2, 0.19),
        (
            "range",
            "r",
            check("range_check", range={"from_inc": 0, "to_exc": 100}, threshold=0.3),
            3,
            0.3,
        ),
        (
            "range_strict",
            "r",
            check("range_check", range={"from_inc": 0, "to_exc": 100}, threshold=0.29),
            3,
            0.29,
        ),
    ]
    project.add_feed(
        "f.yml", _feed(world, [group(name, column, [c]) for name, column, c, _, _ in plan])
    )

    results = by_group(project.run_checks(world.spark))

    for name, _, _, failed, threshold in plan:
        assert_result(results[name], total=10, failed=failed, threshold=threshold, label=name)
    assert [results[name].is_passed for name, *_ in plan] == [True, False] * 4


@pytest.mark.parametrize(
    "threshold",
    [1, 1.0, 1.5, -0.01, -1, "0.1", True, None],
    ids=["one", "one_float", "1.5", "negative_small", "minus_one", "string", "bool", "null"],
)
def test_threshold_outside_the_documented_range_is_rejected_by_validation(
    threshold: object, world: World, project: DQProject
) -> None:
    """ERROR_CODES.md HF-VALIDATION-093 "threshold must be a numeric value",
    HF-VALIDATION-094 "threshold must be greater than or equal to 0 and less than 1";
    CONFIGURATION.md: "a violation stops the run with stage VALIDATION". Nothing is
    read or loaded: no target and no staging table appear."""
    world.create_source("id INT, name STRING", [(1, "a"), (2, None)])
    project.add_feed(
        "f.yml", _feed(world, [group("g", "name", [check("null_check", threshold=threshold)])])
    )

    result = project.run(world.spark)

    assert (result.success, result.stage) == (False, RunStage.VALIDATION), result
    assert not table_exists(world.spark, world.tgt())
    assert tables_in(world.spark, world.staging_db) == []


def test_thresholds_inside_the_documented_range_are_accepted(
    world: World, project: DQProject
) -> None:
    """ERROR_CODES.md HF-VALIDATION-094: 0 <= threshold < 1 is valid. Thresholds 0, 0.0
    and 0.999999 pass validation; the run completes and the target equals the source."""
    world.create_source("id INT, name STRING", [(1, "a"), (2, "b"), (3, "c")])
    groups = [
        group(f"g{i}", "name", [check("null_check", threshold=t)])
        for i, t in enumerate([0, 0.0, 0.999999])
    ]
    project.add_feed("f.yml", _feed(world, groups))

    result = project.run(world.spark)

    assert (result.success, result.stage) == (True, RunStage.COMPLETED), result
    target = table_rows(world.spark, world.tgt())
    assert_same_rows(snapshot(world.spark, world.src()), target, business_columns(target[0]))


def test_every_check_passes_on_an_empty_dataset(world: World, project: DQProject) -> None:
    """QA-REFUTES C21 (as a code defect). README: "without [a threshold], any failing row
    fails the check" - an empty source has no failing row, so null_check,
    not_blank_check, duplicate_check, range_check (numeric and timestamp) and
    custom_check all pass with total = failed = passed = 0. The docs never say this
    explicitly (doc gap reported with C21)."""
    world.create_source("id INT, name STRING, ts STRING")
    src = world.src()
    checks = [
        group("e_null", "id", [check("null_check")]),
        group("e_blank", "name", [check("not_blank_check")]),
        group("e_dup", "id", [check("duplicate_check")]),
        group("e_range", "id", [check("range_check", range={"from_inc": 0, "to_exc": 5})]),
        group(
            "e_range_ts",
            "ts",
            [
                check(
                    "range_check",
                    range={
                        "from_inc": "2026-01-01",
                        "to_exc": "2027-01-01",
                        "spark_timestamp_format": "yyyy-MM-dd",
                    },
                )
            ],
        ),
        group(
            "e_custom",
            "id",
            [
                check(
                    "custom_check",
                    sql_query_full_dataset=f"SELECT * FROM {src}",
                    sql_query_fail_dataset=f"SELECT * FROM {src} WHERE id IS NULL",
                )
            ],
        ),
    ]
    project.add_feed("f.yml", _feed(world, checks))

    results = by_group(project.run_checks(world.spark))

    assert snapshot(world.spark, src) == []
    assert sorted(results) == sorted(g["check_group_identifier"] for g in checks)
    for name, result in results.items():
        assert (result.total_rows, result.failed_rows, result.passed_rows) == (0, 0, 0), name
        assert result.is_passed is True, name
