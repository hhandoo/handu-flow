"""The configuration that is loaded is the configuration that was validated (C13).

Contract:
- CONFIGURATION.md, introduction: "Orchestrator.run() validates the directory,
  config.ini and every feed before it reads any data."
- README: "Validated before anything runs. [...] An invalid project stops before any
  data is read or written."

Invariant, not stated in docs: a run loads exactly the feed definitions it validated.
The edit is made at an exact point with monkeypatch: the Orchestrator's ValidationRunner
is replaced by a subclass that changes the project right after (or right before) the
real validation runs. No sleeps, no threads.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml
from hf_qa_helpers import assert_same_rows, latest_version, snapshot, table_rows
from hf_qa_validation_support import Names, bad_feed, good_feed, run_project
from pyspark.sql import SparkSession

from handuflow.orchestrator import orchestrator as orchestrator_module
from handuflow.orchestrator.run_result import RunStage
from handuflow.platform.validation import ValidationRunner


def _patch_validation(
    monkeypatch: pytest.MonkeyPatch,
    *,
    before: Callable[[], None] | None = None,
    after: Callable[[], None] | None = None,
) -> list[int]:
    calls: list[int] = []

    class EditingRunner(ValidationRunner):
        def run(self, *, raise_on_failure: bool = False) -> Any:
            if before is not None:
                before()
            results = super().run(raise_on_failure=raise_on_failure)
            calls.append(len(results))
            if after is not None:
                after()
            return results

    monkeypatch.setattr(orchestrator_module, "ValidationRunner", EditingRunner)
    return calls


def test_feed_edited_after_validation_is_not_loaded_unvalidated(
    names: Names, tmp_path: Path, val_spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for QA defect C13 (fixed): LoadManager re-reads feed files after validation.

    CONFIGURATION.md: every feed is validated "before it reads any data". The feed file
    is valid at validation (target ``validated_tgt``) and is rewritten right after the
    validation returns (target ``unvalidated_tgt``, which nothing validated). Expected:
    the run loads the validated definition (validated_tgt equals the pinned source
    snapshot) and never creates unvalidated_tgt. (Refusing the run because the file
    changed would also keep the invariant; the test then fails on the first assert,
    with the outcome in the message.)
    """
    project = names.project(tmp_path / "project")
    project.add_feed("sales/orders.yml", bad_feed(names, feed_id="orders", target="validated_tgt"))
    edited = bad_feed(names, feed_id="orders", target="unvalidated_tgt")
    path = project.root / "feed_configuration" / "sales" / "orders.yml"
    calls = _patch_validation(
        monkeypatch,
        after=lambda: path.write_text(yaml.safe_dump(edited, sort_keys=False), "utf-8"),
    )
    version = latest_version(val_spark, f"{names.source_db}.src")

    outcome = run_project(project, val_spark)

    assert calls, "the patched validation did not run"
    assert outcome.error is None and outcome.result is not None, outcome.describe()
    assert outcome.result.stage == RunStage.COMPLETED, outcome.describe()
    tables = {r["tableName"] for r in val_spark.sql(f"SHOW TABLES IN {names.target_db}").collect()}
    assert tables == {"validated_tgt"}, (
        f"the run loaded a feed definition that was never validated; tables: {tables}"
    )
    assert_same_rows(
        snapshot(val_spark, f"{names.source_db}.src", version),
        table_rows(val_spark, f"{names.target_db}.validated_tgt"),
        ["id", "name"],
    )


def test_feed_added_after_configuration_is_validated_only_if_loaded(
    names: Names, tmp_path: Path, val_spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for QA defect C13 (fixed) (discovery part): validation and loading see different file sets.

    A feed file appears after SystemConfigurator.configure() listed the feeds and just
    before validation runs (a deployment syncing files during the run). Validation
    rescans the folder and validates it; the loader uses the list captured at configure
    time. Invariant, not stated in docs: the run validates exactly the feeds it loads, so
    "the file was validated" (its "Validating feed metadata" log line) must imply "its
    target was loaded" for a run that reports COMPLETED.
    """
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    late = project.root / "feed_configuration" / "sales" / "late_feed.yml"
    late_feed = bad_feed(names, feed_id="late_feed", target="late_tgt")
    _patch_validation(
        monkeypatch,
        before=lambda: late.write_text(yaml.safe_dump(late_feed, sort_keys=False), "utf-8"),
    )

    outcome = run_project(project, val_spark)

    assert outcome.error is None and outcome.result is not None, outcome.describe()
    assert outcome.result.stage == RunStage.COMPLETED, outcome.describe()
    validated = f"Validating feed metadata: {late}" in project.log_text()
    loaded = val_spark.catalog.tableExists(f"{names.target_db}.late_tgt")
    assert validated == loaded, (
        f"late_feed.yml validated={validated} but loaded={loaded}: the run reported "
        "COMPLETED for a different set of feeds than it validated"
    )
