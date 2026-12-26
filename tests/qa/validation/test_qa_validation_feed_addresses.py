"""Invalid addresses, load types and enforce_schema are rejected at VALIDATION.

Each case breaks one part of an otherwise valid FULL_LOAD feed (``bad_feed``) in a
project that also holds a valid FULL_LOAD feed (``good_feed``). A run that got past
validation would create the good feed's target, which the catalog oracle would show.

Contract: CONFIGURATION.md, introduction ("Each rule below is enforced by a validation
[...]; a violation stops the run with stage VALIDATION and an HF-VALIDATION-* code"),
its load_details / source and target / feed_specs (enforce_schema) rules, the codes of
ERROR_CODES.md, load-types.md Preconditions (formats and custom_selection of the
change-feed types are checked at "validation"), and README: "every feed's keys, types,
addresses, load type and checks" are validated; "An invalid project stops before any
data is read or written."
"""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_qa_validation_support import (
    Mutation,
    Names,
    check_rejected_at_validation,
    mut_all,
    mut_set,
    project_with_bad_feed,
    schema_field,
    schema_field_without,
    struct_schema,
)
from pyspark.sql import SparkSession

# case id -> (mutation of bad_feed, documented code from ERROR_CODES.md)
ADDRESS_CASES: dict[str, tuple[Mutation, str]] = {
    # --- invalid addresses
    "source_namespace_empty_list": (mut_set("source.namespace", []), "HF-VALIDATION-035"),
    "source_namespace_blank_part": (mut_set("source.namespace", ["  "]), "HF-VALIDATION-035"),
    "source_namespace_blank_string": (mut_set("source.namespace", "   "), "HF-VALIDATION-035"),
    "source_namespace_int": (mut_set("source.namespace", 5), "HF-VALIDATION-035"),
    "source_name_null": (mut_set("source.name", None), "HF-VALIDATION-035"),
    "source_name_blank": (mut_set("source.name", ""), "HF-VALIDATION-035"),
    "source_catalog_int": (mut_set("source.catalog", 5), "HF-VALIDATION-035"),
    "target_name_null": (mut_set("target.name", None), "HF-VALIDATION-038"),
    "target_namespace_empty_list": (mut_set("target.namespace", []), "HF-VALIDATION-038"),
    "target_namespace_nested_list": (mut_set("target.namespace", [["x"]]), "HF-VALIDATION-038"),
    # --- unsupported load types
    "load_type_unknown": (mut_set("load_details.type", "SCD_TYPE_1"), "HF-VALIDATION-032"),
    "load_type_lowercase": (mut_set("load_details.type", "full_load"), "HF-VALIDATION-032"),
    "load_type_padded": (mut_set("load_details.type", " FULL_LOAD"), "HF-VALIDATION-032"),
    "load_type_blank": (mut_set("load_details.type", ""), "HF-VALIDATION-031"),
    "load_type_int": (mut_set("load_details.type", 5), "HF-VALIDATION-031"),
    "load_type_null": (mut_set("load_details.type", None), "HF-VALIDATION-031"),
    "change_feed_type_with_csv_source": (
        mut_all(mut_set("load_details.type", "APPEND_LOAD"), mut_set("source.format", "csv")),
        "HF-VALIDATION-103",
    ),
    "change_feed_type_with_custom_selection": (
        mut_all(
            mut_set("load_details.type", "INCREMENTAL_CDC"),
            mut_set("feed_specs.custom_selection", {"enabled": True, "sql_file": "q.sql"}),
        ),
        "HF-VALIDATION-104",
    ),
    # --- enforce_schema
    "enforce_schema_list": (mut_set("feed_specs.enforce_schema", []), "HF-VALIDATION-050"),
    "enforce_schema_type_map": (
        mut_set("feed_specs.enforce_schema", struct_schema(schema_field(), type_="map")),
        "HF-VALIDATION-051",
    ),
    "enforce_schema_no_fields": (
        mut_set("feed_specs.enforce_schema", {"type": "struct", "fields": []}),
        "HF-VALIDATION-052",
    ),
    "enforce_schema_field_string": (
        mut_set("feed_specs.enforce_schema", {"type": "struct", "fields": ["id"]}),
        "HF-VALIDATION-053",
    ),
    "enforce_schema_field_without_name": (
        mut_set("feed_specs.enforce_schema", struct_schema(schema_field_without("name"))),
        "HF-VALIDATION-054",
    ),
    "enforce_schema_varchar": (
        mut_set("feed_specs.enforce_schema", struct_schema(schema_field(type_="varchar(10)"))),
        "HF-VALIDATION-055",
    ),
    "enforce_schema_array": (
        mut_set("feed_specs.enforce_schema", struct_schema(schema_field(type_="array<string>"))),
        "HF-VALIDATION-055",
    ),
    "enforce_schema_struct_type": (
        mut_set("feed_specs.enforce_schema", struct_schema(schema_field(type_="struct<a:int>"))),
        "HF-VALIDATION-055",
    ),
    "enforce_schema_type_int": (
        mut_set("feed_specs.enforce_schema", struct_schema(schema_field(type_=5))),
        "HF-VALIDATION-055",
    ),
    "enforce_schema_nullable_string": (
        mut_set("feed_specs.enforce_schema", struct_schema(schema_field(nullable="yes"))),
        "HF-VALIDATION-056",
    ),
    "enforce_schema_metadata_missing": (
        mut_set("feed_specs.enforce_schema", struct_schema(schema_field_without("metadata"))),
        "HF-VALIDATION-057",
    ),
}


@pytest.mark.parametrize("case", sorted(ADDRESS_CASES))
def test_invalid_address_load_type_or_schema_is_rejected_at_validation(
    case: str, names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """One broken address, load type or enforce_schema: VALIDATION, documented code.

    CONFIGURATION.md (introduction, "source and target", "load_details", "feed_specs")
    and ERROR_CODES.md; README: "An invalid project stops before any data is read or
    written."
    """
    mutate, expected_code = ADDRESS_CASES[case]
    project = project_with_bad_feed(names, tmp_path / "project", mutate)

    check_rejected_at_validation(project, val_spark, expected_code, label=case)


ILLEGAL_TARGETS = {
    "space_and_bang_in_name": ("target.name", "bad name!"),
    "dot_in_name": ("target.name", "bad.name"),
    "hyphen_in_name": ("target.name", "bad-name"),
    "space_in_namespace": ("target.namespace", ["bad schema"]),
}


@pytest.mark.parametrize("case", sorted(ILLEGAL_TARGETS))
def test_target_identifier_spark_cannot_create_is_rejected(
    case: str, names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Regression for QA defect NEW-validation-2 (fixed): bad target names passed.

    README, "Why handu-flow": the project is validated first, including "every feed's
    keys, types, addresses", and "An invalid project stops before any data is read or
    written." A target table or schema name the session catalog refuses
    (INVALID_SCHEMA_OR_RELATION_NAME: only letters, digits and underscores) can never
    be loaded, so it is an invalid address. Validation only checks for non-blank
    strings: the run passes validation, creates the staging database, and then the load
    raises (space_and_bang_in_name also has a valid feed in the project, whose load
    commits). Expected: stage VALIDATION, no change (no HF-VALIDATION code is documented
    for this, so any one is accepted).
    """
    path, value = ILLEGAL_TARGETS[case]
    project = project_with_bad_feed(
        names,
        tmp_path / "project",
        mut_set(path, value),
        with_good_feed=case == "space_and_bang_in_name",
    )

    check_rejected_at_validation(project, val_spark, None, label=case)


IMPOSSIBLE_DECIMALS = {
    "precision_above_38": "decimal(40,2)",
    "scale_above_precision": "decimal(5,10)",
    "precision_zero": "decimal(0,0)",
}


@pytest.mark.parametrize("case", sorted(IMPOSSIBLE_DECIMALS))
def test_enforce_schema_decimal_spark_cannot_represent_is_rejected(
    case: str, names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Regression for QA defect NEW-validation-3 (fixed): impossible decimals passed.

    CONFIGURATION.md, feed_specs: enforce_schema types include "decimal(p,s)";
    ERROR_CODES.md HF-VALIDATION-055 "Each enforce_schema field must have a valid Spark
    data type." Spark decimals need 1 <= p <= 38 and 0 <= s <= p, so decimal(40,2),
    decimal(5,10) and decimal(0,0) are not valid Spark data types. The validator only
    matches the pattern decimal(\\d+,\\d+); the load then fails after validation
    (HF-DISPATCH-002; with decimal(0,0) an empty staging database is left behind).
    """
    decimal_type = IMPOSSIBLE_DECIMALS[case]
    schema = struct_schema(schema_field("id", decimal_type), schema_field("name", "string"))
    project = project_with_bad_feed(
        names,
        tmp_path / "project",
        mut_set("feed_specs.enforce_schema", schema),
        with_good_feed=False,
    )

    check_rejected_at_validation(project, val_spark, "HF-VALIDATION-055", label=case)


def test_enforce_schema_with_duplicate_field_names_is_rejected(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Regression for QA defect NEW-validation-4 (fixed): a field name twice passed.

    CONFIGURATION.md, feed_specs: enforce_schema is "Optional Spark struct" whose
    fields are selected and cast ("select and cast to these fields"). A Spark struct
    cannot select one column twice under the same name (the load fails with
    AMBIGUOUS_REFERENCE), so the schema is invalid; README: "An invalid project stops
    before any data is read or written." Expected stage VALIDATION and no change.
    """
    schema = struct_schema(schema_field("id", "integer"), schema_field("id", "string"))
    project = project_with_bad_feed(
        names,
        tmp_path / "project",
        mut_set("feed_specs.enforce_schema", schema),
        with_good_feed=False,
    )

    check_rejected_at_validation(project, val_spark, None, label="duplicate field")
