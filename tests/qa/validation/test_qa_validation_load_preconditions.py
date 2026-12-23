"""Problems validation does not cover by design: reserved source columns, missing sources.

These are load-time preconditions in the contract, not validation rules, so the
documented outcome is a load error, raised by Orchestrator.run() as DataFlowError
HF-DISPATCH-002 with the load error as its cause, and nothing written.

Contract:
- load-types.md, standard load sequence step 3: "Check preconditions (below). Any
  failure stops the load before anything is written." Preconditions table: "No source
  column starts with __x_ or is named _change_type, _commit_version or
  _commit_timestamp | all | load | RESERVED_COLUMN".
- ERROR_CODES.md: HF-LOAD-001 SOURCE_NOT_FOUND "The source table of the feed does not
  exist."; HF-LOAD-015 RESERVED_COLUMN; HF-DISPATCH-002 WAVE_FAILED; HF-DATA-QUALITY-010
  TABLE_NOT_FOUND.
- API_REFERENCE.md, Orchestrator: "A load failure is logged and raised as DataFlowError
  (HF-DISPATCH-002) with the failing feed's exception as __cause__."

Each project has a single feed, so "nothing written" is checked on the whole catalog
(no staging or target database or table may appear, the source must not change).
"""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_qa_helpers import World, feed_yaml
from hf_qa_validation_support import (
    ValProject,
    assert_catalog_unchanged,
    capture_catalog,
    code_of,
    error_cause,
    run_project,
)

from handuflow.orchestrator.run_result import RunStage

RESERVED = {
    "full_load_x_prefix": ("FULL_LOAD", "id INT, __x_run_id STRING", True),
    "full_load_change_type": ("FULL_LOAD", "id INT, _change_type STRING", False),
    "full_load_commit_timestamp": ("FULL_LOAD", "id INT, _commit_timestamp TIMESTAMP", False),
    "append_load_x_prefix": ("APPEND_LOAD", "id INT, __x_note STRING", True),
    "incremental_cdc_x_prefix": ("INCREMENTAL_CDC", "id INT, __x_note STRING", True),
    "scd_type_2_x_prefix": ("SCD_TYPE_2", "id INT, __x_note STRING", True),
}


@pytest.mark.parametrize("case", sorted(RESERVED))
def test_reserved_source_column_stops_the_load_before_anything_is_written(
    case: str, world: World, tmp_path: Path
) -> None:
    """A reserved source column: HF-DISPATCH-002 caused by HF-LOAD-015, nothing written.

    load-types.md step 3 ("Any failure stops the load before anything is written") and
    the RESERVED_COLUMN precondition; API_REFERENCE.md (raised as DataFlowError
    HF-DISPATCH-002 with the feed's error as __cause__).
    """
    load_type, schema, change_feed = RESERVED[case]
    world.create_source(schema, change_feed=change_feed)
    world.spark.sql(f"INSERT INTO {world.src()} SELECT 1, NULL")
    project = ValProject(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed(
        "sales/reserved_feed.yml",
        feed_yaml("reserved_feed", load_type, (world.source_db, "src"), (world.target_db, "tgt")),
    )
    before = capture_catalog(world.spark)

    outcome = run_project(project, world.spark)

    after = capture_catalog(world.spark)
    assert_catalog_unchanged(before, after, case)
    assert code_of(outcome.error) == "HF-DISPATCH-002", outcome.describe()
    assert code_of(error_cause(outcome.error)) == "HF-LOAD-015", outcome.describe()


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_missing_source_table_fails_the_load_without_writing(
    load_type: str, world: World, tmp_path: Path
) -> None:
    """A source table that does not exist (only POST_LOAD checks): HF-LOAD-001, no write.

    Validation does not check that tables exist (CONFIGURATION.md lists no such rule);
    the load does. ERROR_CODES.md HF-LOAD-001 SOURCE_NOT_FOUND; load-types.md step 3: a
    failed precondition "stops the load before anything is written". Expected:
    HF-DISPATCH-002 caused by HF-LOAD-001 and an unchanged catalog.
    """
    project = ValProject(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed(
        "sales/orphan_feed.yml",
        feed_yaml("orphan_feed", load_type, (world.source_db, "no_such"), (world.target_db, "tgt")),
    )
    before = capture_catalog(world.spark)

    outcome = run_project(project, world.spark)

    after = capture_catalog(world.spark)
    assert_catalog_unchanged(before, after, load_type)
    assert code_of(outcome.error) == "HF-DISPATCH-002", outcome.describe()
    assert code_of(error_cause(outcome.error)) == "HF-LOAD-001", outcome.describe()


def test_missing_source_table_with_pre_load_check_changes_nothing(
    world: World, tmp_path: Path
) -> None:
    """A missing source with a PRE_LOAD check: the run stops before loading, no change.

    Orchestrator.run docstring: nothing is loaded after a failed pre-load check;
    API_REFERENCE.md: DataQualityError is raised for "check configuration problems"
    (HF-DATA-QUALITY-010 TABLE_NOT_FOUND). Accepted outcomes: the run raises
    HF-DATA-QUALITY-010, or returns RunResult(stage=PRE_LOAD_CHECKS); either way the
    catalog is unchanged.
    """
    checks = [
        {
            "check_group_identifier": "orphan_pre_ids",
            "description": "source ids are present",
            "run_type": "PRE_LOAD",
            "column": "id",
            "checks": [{"name": "null_check"}],
        }
    ]
    project = ValProject(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed(
        "sales/orphan_feed.yml",
        feed_yaml(
            "orphan_feed",
            "FULL_LOAD",
            (world.source_db, "no_such"),
            (world.target_db, "tgt"),
            checks=checks,
        ),
    )
    before = capture_catalog(world.spark)

    outcome = run_project(project, world.spark)

    after = capture_catalog(world.spark)
    assert_catalog_unchanged(before, after, "pre-load missing source")
    raised_010 = code_of(outcome.error) == "HF-DATA-QUALITY-010"
    stopped_pre_load = (
        outcome.result is not None and outcome.result.stage == RunStage.PRE_LOAD_CHECKS
    )
    assert raised_010 or stopped_pre_load, outcome.describe()
