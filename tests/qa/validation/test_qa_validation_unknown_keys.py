"""Misspelled optional keys (C09) must not be silently ignored.

Contract:
- CONFIGURATION.md documents the complete key set of every section (feed_meta,
  load_details, source and target, feed_specs, data_quality_checks) and, for checks,
  states "Unknown parameters are rejected." (HF-VALIDATION-084, which the suite shows
  is enforced: test_qa_validation_feed_fields.py::...[unknown_check_parameter]).
- README: "every feed's keys, types, addresses, load type and checks" are validated
  and "An invalid project stops before any data is read or written."

For the other sections the docs do not say "unknown keys are rejected": the invariant
asserted is that a key the framework does not know is not silently dropped, because a
misspelled optional key changes what is loaded with no error (each case below says how).
No HF-VALIDATION code is documented for it, so any HF-VALIDATION code is accepted.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_qa_validation_support import (
    Names,
    check_rejected_at_validation,
    good_feed,
    mut_set,
    project_with_bad_feed,
    run_project,
)
from pyspark.sql import SparkSession

from handuflow.orchestrator.run_result import RunStage

MISSPELLINGS = {
    # feed_meta.depend_on: the feed loses its ordering and runs in the same wave as the
    # feed it should wait for.
    "feed_meta_depend_on": ("feed_meta.depend_on", ["good_feed"]),
    # composit_key: INCREMENTAL_CDC / SCD_TYPE_2 would key on primary_key alone.
    "feed_specs_composit_key": ("feed_specs.composit_key", ["id", "name"]),
    # parition_columns: the target is silently unpartitioned.
    "feed_specs_parition_columns": ("feed_specs.parition_columns", ["name"]),
    # enforce_shema: no select/cast happens.
    "feed_specs_enforce_shema": (
        "feed_specs.enforce_shema",
        {
            "type": "struct",
            "fields": [{"name": "id", "type": "long", "nullable": False, "metadata": {}}],
        },
    ),
    # optimise_command: OPTIMIZE never runs.
    "feed_specs_optimise_command": ("feed_specs.optimise_command", {"enabled": True}),
    # target.catalogue: the feed writes to the session default catalog instead.
    "target_catalogue": ("target.catalogue", "spark_catalog"),
    # load_details.mode: an unknown load setting next to type, silently ignored.
    "load_details_mode": ("load_details.mode", "incremental"),
}


@pytest.mark.parametrize("case", sorted(MISSPELLINGS))
def test_misspelled_optional_key_is_rejected(
    case: str, names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Regression for QA defect C09 (fixed): unknown (misspelled) optional keys passed.

    CONFIGURATION.md lists every key of each section and states for checks that
    "Unknown parameters are rejected."; README: "every feed's keys [...] are validated"
    and "An invalid project stops before any data is read or written". Invariant, not
    stated in docs for these sections: an unknown key is rejected at stage VALIDATION,
    with no change, instead of being dropped (see MISSPELLINGS for the effect of each).
    """
    path, value = MISSPELLINGS[case]
    project = project_with_bad_feed(
        names,
        tmp_path / "project",
        mut_set(path, value),
        with_good_feed=case == "feed_meta_depend_on",  # the feed it names must exist
    )

    check_rejected_at_validation(project, val_spark, None, label=case)


def test_correctly_spelled_optional_keys_are_accepted(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Control for C09: the documented spellings of the same keys pass validation.

    CONFIGURATION.md feed YAML example. Guards the C09 cases against an otherwise invalid
    project: with the documented key names the same feed loads (COMPLETED). The correct
    depends_on spelling is covered by
    test_qa_validation_dependencies.py::test_valid_dependency_chain_is_accepted.
    """
    feed = good_feed(names, feed_id="bad_feed", target="bad_tgt")
    feed["feed_specs"]["composite_key"] = ["id", "name"]
    feed["feed_specs"]["partition_columns"] = ["name"]
    feed["feed_specs"]["enforce_schema"] = {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "long", "nullable": False, "metadata": {}},
            {"name": "name", "type": "string", "nullable": True, "metadata": {}},
        ],
    }
    feed["feed_specs"]["optimize_command"] = {"enabled": True}
    feed["target"]["catalog"] = "spark_catalog"
    project = names.project(tmp_path / "project")
    project.add_feed("sales/bad_feed.yml", feed)

    outcome = run_project(project, val_spark)

    assert outcome.error is None and outcome.result is not None, outcome.describe()
    assert outcome.result.stage == RunStage.COMPLETED, outcome.describe()
