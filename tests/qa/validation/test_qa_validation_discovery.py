"""Feed discovery: the files validation checks must be the files the run loads.

C01: a feed folder named like LOGGING.log_directory_name (``logs`` here) inside
feed_configuration. C03: a symlinked feed folder.

Contract:
- CONFIGURATION.md: a project holds "one YAML file (.yml) per feed, in any sub-folder
  layout"; "Orchestrator.run() validates the directory, config.ini and every feed before
  it reads any data"; a violation "stops the run with stage VALIDATION".
- orchestrator.run docstring / ARCHITECTURE.md lifecycle: a failed PRE_LOAD check stops
  the run (stage PRE_LOAD_CHECKS) and "nothing is loaded after a failed validation or
  pre-load check"; success means validation, checks and loads "all passed".
- RunResult docstring: "success is True only when validation, the pre-load checks, the
  loads and the post-load checks all passed".
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml
from hf_qa_helpers import assert_same_rows, snapshot, table_rows
from hf_qa_validation_support import (
    Names,
    assert_catalog_unchanged,
    bad_feed,
    capture_catalog,
    check_rejected_at_validation,
    good_feed,
    run_project,
)
from pyspark.sql import SparkSession

from handuflow.orchestrator.run_result import RunStage


def _events_feed(names: Names, case: str) -> dict[str, Any]:
    feed = bad_feed(names, feed_id="events_feed", target="events_tgt")
    if case == "target_of_another_feed":
        feed["target"]["name"] = "good_tgt"
        feed["feed_meta"]["depends_on"] = ["good_feed"]  # serial, deterministic
    elif case == "vacuum_hours_out_of_range":
        feed["feed_meta"]["vacuum_hours"] = 1
    elif case == "run_type_lowercase":
        group = feed["data_quality_checks"][0]
        group["run_type"] = "pre_load"
        group["column"] = "name"  # src.name holds a NULL: the check would fail
    return feed


LOG_FOLDER_CASES = {
    "target_of_another_feed": ("logs/events_feed.yml", "HF-VALIDATION-105"),
    "vacuum_hours_out_of_range": ("logs/events_feed.yml", "HF-VALIDATION-028"),
    "run_type_lowercase": ("logs/events_feed.yml", "HF-VALIDATION-075"),
    "nested_logs_folder": ("sales/logs/events_feed.yml", "HF-VALIDATION-028"),
}


@pytest.mark.parametrize("case", sorted(LOG_FOLDER_CASES))
def test_feed_in_folder_named_like_the_log_directory_is_validated(
    case: str, names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Regression for QA defect C01 (fixed): feeds under feed_configuration/**/logs/ skip every validation rule.

    CONFIGURATION.md: feeds may use "any sub-folder layout" and every feed is validated
    before any data is read; a violation stops the run at stage VALIDATION with the
    documented code (105 target written by several feeds, 028 vacuum_hours out of range,
    075 invalid run_type). The project's log_directory_name is ``logs`` (README default).
    Observed: validation ignores any folder of that name at any depth, while the
    configurator still hands the file to the DQ manager and the loader.
    """
    relative, expected_code = LOG_FOLDER_CASES[case]
    kind = "vacuum_hours_out_of_range" if case == "nested_logs_folder" else case
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    project.add_feed(relative, _events_feed(names, kind))

    check_rejected_at_validation(project, val_spark, expected_code, label=case)


def test_valid_feed_outside_a_logs_folder_is_control(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Control for C01: the same invalid feed in an ordinary folder is rejected (028).

    CONFIGURATION.md feed_meta: vacuum_hours "Integer from 168 [...] to 26280";
    ERROR_CODES.md HF-VALIDATION-028. Shows the C01 failures come from the folder name.
    """
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    project.add_feed("events/events_feed.yml", _events_feed(names, "vacuum_hours_out_of_range"))

    check_rejected_at_validation(project, val_spark, "HF-VALIDATION-028", label="control")


def _shared_folder(tmp_path: Path, names: Names, *, failing_pre_load: bool) -> Path:
    shared = tmp_path / "shared_feeds"
    shared.mkdir()
    feed = bad_feed(names, feed_id="customers", target="customers_tgt")
    if failing_pre_load:
        feed["data_quality_checks"] = [
            {
                "check_group_identifier": "customers_names",
                "description": "names are present",
                "run_type": "PRE_LOAD",
                "column": "name",
                "checks": [{"name": "null_check"}],
            }
        ]
    (shared / "customers.yml").write_text(yaml.safe_dump(feed, sort_keys=False), "utf-8")
    return shared


def test_feed_in_symlinked_folder_is_loaded(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Regression for QA defect C03 (fixed): a feed in a symlinked sub-folder is validated but never loaded.

    CONFIGURATION.md: feeds in "any sub-folder layout"; RunResult: "success is True only
    when validation, the pre-load checks, the loads and the post-load checks all passed".
    Invariant, not stated in docs: a run that reports COMPLETED loaded every feed that
    validation accepted. Expected: COMPLETED, and customers_tgt equals the pinned source
    snapshot (business columns), as does good_tgt.
    """
    shared = _shared_folder(tmp_path, names, failing_pre_load=False)
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    project.symlinks["feed_configuration/shared"] = shared
    version = int(
        val_spark.sql(f"DESCRIBE HISTORY {names.source_db}.src")
        .selectExpr("max(version)")
        .first()[0]
    )

    outcome = run_project(project, val_spark)

    assert outcome.error is None and outcome.result is not None, outcome.describe()
    assert outcome.result.stage == RunStage.COMPLETED, outcome.describe()
    expected = snapshot(val_spark, f"{names.source_db}.src", version)
    assert_same_rows(expected, table_rows(val_spark, f"{names.target_db}.good_tgt"), ["id", "name"])
    assert val_spark.catalog.tableExists(f"{names.target_db}.customers_tgt"), (
        "the run reported COMPLETED but never loaded the validated feed in the symlinked "
        "folder (customers_tgt does not exist)"
    )
    assert_same_rows(
        expected, table_rows(val_spark, f"{names.target_db}.customers_tgt"), ["id", "name"]
    )


def test_failing_pre_load_check_in_symlinked_folder_stops_the_run(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Regression for QA defect C03 (fixed): the PRE_LOAD checks of a symlinked feed never run.

    Orchestrator.run docstring: "nothing is loaded after a failed validation or
    pre-load check"; ARCHITECTURE.md step 3: "Any failed check -> RunResult(success=False,
    stage=PRE_LOAD_CHECKS)". The symlinked feed's PRE_LOAD null_check on src.name fails
    (one NULL in the source), so the run must stop at PRE_LOAD_CHECKS with no change.
    """
    shared = _shared_folder(tmp_path, names, failing_pre_load=True)
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    project.symlinks["feed_configuration/shared"] = shared
    before = capture_catalog(val_spark)

    outcome = run_project(project, val_spark)

    after = capture_catalog(val_spark)
    assert_catalog_unchanged(before, after, "symlinked pre-load")
    assert outcome.result is not None, outcome.describe()
    assert outcome.result.stage == RunStage.PRE_LOAD_CHECKS, outcome.describe()


def test_symlinked_feed_file_is_validated_and_loaded(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Boundary of C03: a symlinked feed *file* (not folder) is handled consistently.

    Same contract as above. Expected and observed: COMPLETED, and the feed's target
    equals the pinned source snapshot (QA-REFUTES C03 for symlinked files only).
    """
    shared = _shared_folder(tmp_path, names, failing_pre_load=False)
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    project.symlinks["feed_configuration/crm/customers.yml"] = shared / "customers.yml"
    version = int(
        val_spark.sql(f"DESCRIBE HISTORY {names.source_db}.src")
        .selectExpr("max(version)")
        .first()[0]
    )

    outcome = run_project(project, val_spark)

    assert outcome.error is None and outcome.result is not None, outcome.describe()
    assert outcome.result.stage == RunStage.COMPLETED, outcome.describe()
    assert_same_rows(
        snapshot(val_spark, f"{names.source_db}.src", version),
        table_rows(val_spark, f"{names.target_db}.customers_tgt"),
        ["id", "name"],
    )
