"""Invalid feed fields are rejected at stage VALIDATION and change nothing.

Each case breaks one field of an otherwise valid FULL_LOAD feed (``bad_feed``) in a
project that also holds a valid FULL_LOAD feed (``good_feed``). A run that got past
validation would create the good feed's target, which the catalog oracle would show.

Contract: CONFIGURATION.md, introduction ("Each rule below is enforced by a validation
[...]; a violation stops the run with stage VALIDATION and an HF-VALIDATION-* code"),
its feed_meta / load_details / source and target / feed_specs / data_quality_checks
tables, and the codes of ERROR_CODES.md (ValidationErrors). README: "every feed's keys,
types, addresses, load type and checks" are validated and "An invalid project stops
before any data is read or written."
"""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_qa_validation_support import (
    Mutation,
    Names,
    check_rejected_at_validation,
    duplicate_first_group,
    mut_del,
    mut_set,
    project_with_bad_feed,
)
from pyspark.sql import SparkSession

# case id -> (mutation of bad_feed, documented code from ERROR_CODES.md)
FIELD_CASES: dict[str, tuple[Mutation, str]] = {
    # --- missing required fields
    "missing_feed_meta": (mut_del("feed_meta"), "HF-VALIDATION-023"),
    "missing_unique_identifier": (mut_del("feed_meta.unique_identifier"), "HF-VALIDATION-025"),
    "blank_unique_identifier": (mut_set("feed_meta.unique_identifier", "   "), "HF-VALIDATION-025"),
    "unique_identifier_not_string": (
        mut_set("feed_meta.unique_identifier", 42),
        "HF-VALIDATION-025",
    ),
    "missing_vacuum_hours": (mut_del("feed_meta.vacuum_hours"), "HF-VALIDATION-026"),
    "missing_load_details": (mut_del("load_details"), "HF-VALIDATION-029"),
    "missing_load_type": (mut_del("load_details.type"), "HF-VALIDATION-031"),
    "missing_source": (mut_del("source"), "HF-VALIDATION-033"),
    "missing_source_name": (mut_del("source.name"), "HF-VALIDATION-035"),
    "missing_source_namespace": (mut_del("source.namespace"), "HF-VALIDATION-035"),
    "missing_source_format": (mut_del("source.format"), "HF-VALIDATION-035"),
    "missing_target": (mut_del("target"), "HF-VALIDATION-036"),
    "missing_target_name": (mut_del("target.name"), "HF-VALIDATION-038"),
    "missing_target_namespace": (mut_del("target.namespace"), "HF-VALIDATION-038"),
    "missing_target_format": (mut_del("target.format"), "HF-VALIDATION-038"),
    "missing_feed_specs": (mut_del("feed_specs"), "HF-VALIDATION-039"),
    "missing_primary_key": (mut_del("feed_specs.primary_key"), "HF-VALIDATION-041"),
    "missing_data_quality_checks": (mut_del("data_quality_checks"), "HF-VALIDATION-066"),
    "empty_data_quality_checks": (mut_set("data_quality_checks", []), "HF-VALIDATION-067"),
    "null_data_quality_checks": (mut_set("data_quality_checks", None), "HF-VALIDATION-067"),
    "check_group_without_run_type": (
        mut_del("data_quality_checks.0.run_type"),
        "HF-VALIDATION-074",
    ),
    "check_group_without_column": (mut_del("data_quality_checks.0.column"), "HF-VALIDATION-077"),
    "check_group_without_checks": (mut_del("data_quality_checks.0.checks"), "HF-VALIDATION-079"),
    "check_without_name": (mut_set("data_quality_checks.0.checks", [{}]), "HF-VALIDATION-082"),
    # --- incorrect types
    "vacuum_hours_string": (mut_set("feed_meta.vacuum_hours", "168"), "HF-VALIDATION-027"),
    "vacuum_hours_bool": (mut_set("feed_meta.vacuum_hours", True), "HF-VALIDATION-027"),
    "vacuum_hours_float": (mut_set("feed_meta.vacuum_hours", 168.0), "HF-VALIDATION-027"),
    "vacuum_hours_below_range": (mut_set("feed_meta.vacuum_hours", 167), "HF-VALIDATION-028"),
    "vacuum_hours_above_range": (mut_set("feed_meta.vacuum_hours", 26281), "HF-VALIDATION-028"),
    "primary_key_list": (mut_set("feed_specs.primary_key", ["id"]), "HF-VALIDATION-041"),
    "primary_key_int": (mut_set("feed_specs.primary_key", 5), "HF-VALIDATION-041"),
    "composite_key_string": (mut_set("feed_specs.composite_key", "id"), "HF-VALIDATION-042"),
    "composite_key_empty": (mut_set("feed_specs.composite_key", []), "HF-VALIDATION-042"),
    "composite_key_blank_column": (
        mut_set("feed_specs.composite_key", ["id", " "]),
        "HF-VALIDATION-042",
    ),
    "partition_columns_string": (
        mut_set("feed_specs.partition_columns", "name"),
        "HF-VALIDATION-042",
    ),
    "depends_on_string": (mut_set("feed_meta.depends_on", "good_feed"), "HF-VALIDATION-063"),
    "depends_on_blank_entry": (mut_set("feed_meta.depends_on", [""]), "HF-VALIDATION-063"),
    "pipeline_not_string": (mut_set("feed_meta.pipeline", 5), "HF-VALIDATION-062"),
    "feed_meta_list": (mut_set("feed_meta", ["bad_feed"]), "HF-VALIDATION-024"),
    "load_details_string": (mut_set("load_details", "FULL_LOAD"), "HF-VALIDATION-030"),
    "source_list": (mut_set("source", ["src"]), "HF-VALIDATION-034"),
    "target_string": (mut_set("target", "tgt"), "HF-VALIDATION-037"),
    "feed_specs_list": (mut_set("feed_specs", ["id"]), "HF-VALIDATION-040"),
    "optimize_command_list": (mut_set("feed_specs.optimize_command", []), "HF-VALIDATION-043"),
    "optimize_enabled_string": (
        mut_set("feed_specs.optimize_command", {"enabled": "yes"}),
        "HF-VALIDATION-044",
    ),
    "optimize_where_empty": (
        mut_set("feed_specs.optimize_command", {"enabled": True, "where": {}}),
        "HF-VALIDATION-045",
    ),
    "zorder_by_string": (
        mut_set("feed_specs.optimize_command", {"enabled": True, "zorder_by": "id"}),
        "HF-VALIDATION-046",
    ),
    "custom_selection_string": (mut_set("feed_specs.custom_selection", "x"), "HF-VALIDATION-047"),
    "custom_selection_enabled_string": (
        mut_set("feed_specs.custom_selection", {"enabled": "true", "sql_file": "q.sql"}),
        "HF-VALIDATION-048",
    ),
    "custom_selection_without_sql_file": (
        mut_set("feed_specs.custom_selection", {"enabled": True}),
        "HF-VALIDATION-049",
    ),
    "run_type_lowercase": (
        mut_set("data_quality_checks.0.run_type", "post_load"),
        "HF-VALIDATION-075",
    ),
    "unknown_check_name": (
        mut_set("data_quality_checks.0.checks", [{"name": "nul_check"}]),
        "HF-VALIDATION-083",
    ),
    "unknown_check_parameter": (
        mut_set("data_quality_checks.0.checks", [{"name": "null_check", "treshold": 0.1}]),
        "HF-VALIDATION-084",
    ),
    "threshold_not_numeric": (
        mut_set("data_quality_checks.0.checks", [{"name": "null_check", "threshold": "low"}]),
        "HF-VALIDATION-093",
    ),
    "threshold_out_of_range": (
        mut_set("data_quality_checks.0.checks", [{"name": "null_check", "threshold": 1.5}]),
        "HF-VALIDATION-094",
    ),
    "threshold_not_a_number": (
        mut_set(
            "data_quality_checks.0.checks", [{"name": "null_check", "threshold": float("nan")}]
        ),
        "HF-VALIDATION-094",
    ),
    "duplicate_check_group_identifier": (duplicate_first_group, "HF-VALIDATION-071"),
}


@pytest.mark.parametrize("case", sorted(FIELD_CASES))
def test_invalid_feed_field_is_rejected_at_validation(
    case: str, names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """One broken field: stage VALIDATION, the documented HF-VALIDATION code, no change.

    CONFIGURATION.md (introduction and the per-section tables) and ERROR_CODES.md
    (ValidationErrors); README: "An invalid project stops before any data is read or
    written."
    """
    mutate, expected_code = FIELD_CASES[case]
    project = project_with_bad_feed(names, tmp_path / "project", mutate)

    check_rejected_at_validation(project, val_spark, expected_code, label=case)
