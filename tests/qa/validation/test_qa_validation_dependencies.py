"""depends_on and unique_identifier rules: cycles, self-dependency, unknown ids, duplicates.

Contract:
- CONFIGURATION.md, feed_meta: depends_on is a "List of unique_identifiers that must
  finish before this feed loads. Unknown ids and cycles are rejected."; unique_identifier
  is "Non-empty, unique across all feeds."
- CONFIGURATION.md, introduction: "Orchestrator.run() validates the directory, config.ini
  and every feed before it reads any data. Each rule below is enforced by a validation
  [...]; a violation stops the run with stage VALIDATION and an HF-VALIDATION-* code".
- ERROR_CODES.md: HF-VALIDATION-100 (duplicate unique_identifier), HF-VALIDATION-101
  (depends_on names an unknown feed). No HF-VALIDATION code exists for cycles.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from hf_qa_helpers import assert_same_rows, latest_version, snapshot, table_rows
from hf_qa_validation_support import (
    Names,
    ValProject,
    assert_catalog_unchanged,
    bad_feed,
    capture_catalog,
    check_rejected_at_validation,
    failure_codes,
    good_feed,
    run_project,
    validation_failures,
)
from pyspark.sql import SparkSession

from handuflow.data_quality.manager import DataQualityManager
from handuflow.orchestrator.run_result import RunStage


@pytest.fixture
def dq_phases(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[str]]:
    """Record every DataQualityManager.run(run_type) call of the test (and still run it)."""
    calls: list[str] = []
    original = DataQualityManager.run

    def spy(self: DataQualityManager, run_type: str = "PRE_LOAD") -> Any:
        calls.append(run_type)
        return original(self, run_type)

    monkeypatch.setattr(DataQualityManager, "run", spy)
    yield calls


def _feed(names: Names, feed_id: str, depends_on: list[str] | None = None) -> dict[str, Any]:
    feed = bad_feed(names, feed_id=feed_id, target=f"{feed_id}_tgt")
    if depends_on is not None:
        feed["feed_meta"]["depends_on"] = depends_on
    return feed


CYCLES: dict[str, dict[str, list[str]]] = {
    "self_dependency": {"feed_a": ["feed_a"]},
    "two_feed_cycle": {"feed_a": ["feed_b"], "feed_b": ["feed_a"]},
    "three_feed_cycle": {"feed_a": ["feed_b"], "feed_b": ["feed_c"], "feed_c": ["feed_a"]},
    "cycle_behind_a_valid_dependency": {
        "feed_a": ["good_feed", "feed_b"],
        "feed_b": ["feed_a"],
    },
}


@pytest.mark.parametrize("case", sorted(CYCLES))
def test_dependency_cycle_is_rejected_at_validation(
    case: str,
    names: Names,
    tmp_path: Path,
    val_spark: SparkSession,
    dq_phases: list[str],
) -> None:
    """Regression for QA defect C06 (fixed): depends_on cycles passed validation.

    CONFIGURATION.md, feed_meta: "Unknown ids and cycles are rejected." and introduction:
    every rule "is enforced by a validation [...]; a violation stops the run with stage
    VALIDATION". Orchestrator.run() validates every feed "before it reads any data", so
    no data quality phase (which reads the sources) may run first. Expected: catalog
    unchanged, RunResult(success=False, stage=VALIDATION), no DQ phase run, and the
    validation pass reports an HF-VALIDATION code. Observed: validation passes, PRE_LOAD
    checks run, then LoadPlanner raises DataFlowError (HF-PLANNING-003/004).
    """
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    for feed_id, deps in CYCLES[case].items():
        project.add_feed(f"sales/{feed_id}.yml", _feed(names, feed_id, deps))
    before = capture_catalog(val_spark)

    outcome = run_project(project, val_spark)

    after = capture_catalog(val_spark)
    assert_catalog_unchanged(before, after, case)
    assert outcome.error is None and outcome.result is not None, (
        f"{case}: run() {outcome.describe()}; DQ phases run before it: {dq_phases}"
    )
    assert outcome.result.stage == RunStage.VALIDATION, outcome.describe()
    assert dq_phases == [], f"data quality phases ran before the rejection: {dq_phases}"
    codes = failure_codes(validation_failures(project.root, val_spark))
    assert codes and all(code.startswith("HF-VALIDATION-") for code in codes.values()), codes


def test_unknown_dependency_is_rejected_before_any_check(
    names: Names, tmp_path: Path, val_spark: SparkSession, dq_phases: list[str]
) -> None:
    """depends_on naming a feed that does not exist: VALIDATION, HF-VALIDATION-101.

    CONFIGURATION.md, feed_meta: "Unknown ids and cycles are rejected."; ERROR_CODES.md
    HF-VALIDATION-101. No data quality phase may run first ("validates [...] before it
    reads any data").
    """
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    project.add_feed("sales/feed_a.yml", _feed(names, "feed_a", ["no_such_feed"]))

    check_rejected_at_validation(project, val_spark, "HF-VALIDATION-101", label="unknown dep")

    assert dq_phases == []


def test_dependency_on_a_differently_cased_id_is_unknown(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """depends_on matches unique_identifier exactly: ``GOOD_FEED`` is unknown (101).

    CONFIGURATION.md, feed_meta: depends_on lists "unique_identifiers"; an id that no
    feed has is unknown and rejected (HF-VALIDATION-101). Pins the exact-match rule that
    the duplicate-id tests below rely on.
    """
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    project.add_feed("sales/feed_a.yml", _feed(names, "feed_a", ["GOOD_FEED"]))

    check_rejected_at_validation(project, val_spark, "HF-VALIDATION-101", label="case dep")


def test_duplicate_unique_identifier_in_two_files_is_rejected(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Two files with one unique_identifier: VALIDATION, HF-VALIDATION-100, no change.

    CONFIGURATION.md, feed_meta: unique_identifier "Non-empty, unique across all feeds";
    ERROR_CODES.md HF-VALIDATION-100. The files live in different folders and write
    different targets, so only the identifier rule can reject them.
    """
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    project.add_feed("crm/other_feed.yml", _feed(names, "good_feed"))
    project.feeds["crm/other_feed.yml"]["target"]["name"] = "other_tgt"

    check_rejected_at_validation(project, val_spark, "HF-VALIDATION-100", label="dup id")


VARIANTS = {
    "case_variant": "Good_Feed",
    "trailing_blank": "good_feed ",
    "leading_blank": " good_feed",
}


def test_identifier_variants_are_distinct_feeds_end_to_end(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Identifiers that differ only by case or blanks: validation, planner and loads agree.

    CONFIGURATION.md does not say that unique_identifier is compared ignoring case or
    blanks (only table identifiers are "compared case-insensitively"), and depends_on
    matches exactly (test above). Invariant, not stated in docs: whatever validation
    accepts, the planner must accept too (no HF-PLANNING-001 after a passed validation),
    and each feed loads its own target equal to the pinned source snapshot. One project
    holds ``good_feed``, ``Good_Feed``, ``"good_feed "`` and ``" good_feed"``.
    Observation for the report: such near-duplicate ids are accepted as distinct feeds.
    """
    project: ValProject = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    for case, feed_id in VARIANTS.items():
        feed = _feed(names, feed_id)
        feed["target"]["name"] = f"{case}_tgt"
        feed["data_quality_checks"][0]["check_group_identifier"] = f"{case}_post_rows"
        project.add_feed(f"crm/{case}.yml", feed)
    version = latest_version(val_spark, f"{names.source_db}.src")

    outcome = run_project(project, val_spark)

    assert outcome.error is None and outcome.result is not None, outcome.describe()
    assert outcome.result.stage == RunStage.COMPLETED, outcome.describe()
    expected = snapshot(val_spark, f"{names.source_db}.src", version)
    for target in ["good_tgt", *(f"{case}_tgt" for case in VARIANTS)]:
        assert_same_rows(
            expected, table_rows(val_spark, f"{names.target_db}.{target}"), ["id", "name"]
        )


def test_valid_dependency_chain_is_accepted(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Control: an acyclic chain passes validation and loads every feed.

    CONFIGURATION.md, feed_meta (depends_on). Guards the cycle tests against a project
    that is invalid for another reason: the same feeds without the back edge load.
    """
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    project.add_feed("sales/feed_a.yml", _feed(names, "feed_a", ["good_feed"]))
    before = capture_catalog(val_spark)

    outcome = run_project(project, val_spark)

    assert outcome.error is None and outcome.result is not None, outcome.describe()
    assert outcome.result.stage == RunStage.COMPLETED, outcome.describe()
    after = capture_catalog(val_spark)
    assert_catalog_unchanged(before, {db: after[db] for db in before}, "chain")
    assert set(after[names.target_db]) == {"good_tgt", "feed_a_tgt"}
