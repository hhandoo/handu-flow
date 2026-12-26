"""Data quality range bounds and column names cannot change the check's logic.

Contract: README.md "Data quality checks": range_check fails a row outside
[from_inc, to_exc); null_check fails a NULL. docs/ERROR_CODES.md HF-DATA-QUALITY codes.
The checks build Spark Column expressions (F.col / F.lit), not SQL text; these tests
confirm that SQL fragments in bounds or column names are taken literally.

Oracle: plain Python over the source rows (string comparison of ASCII text equals
Spark's binary string ordering).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from hf_qa_helpers import Project, World, close_logger, feed_yaml

from handuflow.data_quality import DataQualityError, DataQualityManager
from handuflow.platform.configurator import SystemConfigurator

SCHEMA = "id INT, code STRING"
ROWS = [(1, "a"), (2, "b"), (3, "c"), (4, "x' OR '1'='1"), (5, "zz"), (6, "b2")]


def _run_checks(world: World, tmp_path: Path, column: str, checks: list[dict[str, Any]]):
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed(
        "f.yml",
        feed_yaml(
            "f1",
            "FULL_LOAD",
            (world.source_db, "src"),
            (world.target_db, "tgt"),
            checks=[
                {
                    "check_group_identifier": "sec_dq",
                    "description": "injection probe",
                    "run_type": "PRE_LOAD",
                    "column": column,
                    "checks": checks,
                }
            ],
        ),
    )
    project.write()
    context = SystemConfigurator(str(project.root), world.spark).configure()
    try:
        return DataQualityManager(context).run("PRE_LOAD")
    finally:
        close_logger(project.system_name)


@pytest.mark.parametrize(
    ("from_inc", "to_exc"),
    [("a' OR '1'='1", "c"), ("a", "c') OR (1=1"), ("b", "zz`) --")],
)
def test_range_check_bounds_with_sql_fragments_are_literal(
    world: World, tmp_path: Path, from_inc: str, to_exc: str
) -> None:
    """QA-REFUTES (range bounds are not spliced into SQL). README range_check: a row
    fails when "the value is outside [from_inc, to_exc)". The oracle applies exactly that
    string comparison in Python (no NULLs in the data: NULL handling is the dq area's).
    A bound such as ``a' OR '1'='1`` is just a string bound.
    """
    world.create_source(SCHEMA, ROWS)
    results = _run_checks(
        world,
        tmp_path,
        "code",
        [
            {
                "name": "range_check",
                "range": {"from_inc": from_inc, "to_exc": to_exc},
                "threshold": 1,
            }
        ],
    )
    expected_failed = sum(1 for _, code in ROWS if not (from_inc <= code < to_exc))
    assert len(results) == 1
    assert results[0].total_rows == len(ROWS)
    assert results[0].failed_rows == expected_failed, results[0]


@pytest.mark.parametrize(
    "column",
    ["id` IS NULL OR `id", "id) OR (1=1", "id; DROP TABLE x --"],
)
def test_check_column_with_sql_fragment_is_reported_as_missing(
    world: World, tmp_path: Path, column: str
) -> None:
    """QA-REFUTES (column names are not spliced into SQL). ERROR_CODES.md: a check on a
    column the table does not have raises COLUMN_NOT_FOUND; the source is unchanged."""
    world.create_source(SCHEMA, ROWS)
    with pytest.raises(DataQualityError) as raised:
        _run_checks(world, tmp_path, column, [{"name": "null_check"}])
    assert raised.value.code == "HF-DATA-QUALITY-011", raised.value  # COLUMN_NOT_FOUND
    assert sorted(r["id"] for r in world.spark.table(world.src()).collect()) == [1, 2, 3, 4, 5, 6]
