"""Stage 2, rule 7: EnforceDataQualityChecks checks data_quality_checks in every feed."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hf_validation_helpers import DELETE, valid_feed

from handuflow.platform.exceptions.errors.validation import ValidationErrors as VE
from handuflow.platform.validation.validations.enforce_data_quality_checks import (
    EnforceDataQualityChecks,
)

RULE = EnforceDataQualityChecks()

GROUP = "data_quality_checks.0"
CHECK = f"{GROUP}.checks.0"

RANGE_CHECK = {"name": "range_check", "range": {"from_inc": "0", "to_exc": "100"}}
DATE_RANGE_CHECK = {
    "name": "range_check",
    "range": {
        "from_inc": "2026-01-01",
        "to_exc": "2027-01-01",
        "spark_timestamp_format": "yyyy-MM-dd",
    },
}
CUSTOM_CHECK = {
    "name": "custom_check",
    "sql_query_full_dataset": "SELECT * FROM {table}",
    "sql_query_fail_dataset": "SELECT * FROM {table} WHERE id < 0",
}


@pytest.fixture
def dq_dir(make_hf_dir: Callable[..., Path]) -> Callable[..., Path]:
    def _dq_dir(changes: dict[str, Any]) -> Path:
        return make_hf_dir({"orders/orders.yml": valid_feed(**changes)})

    return _dq_dir


def test_one_null_check_passes(
    dq_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    One PRE_LOAD group with a null_check is valid.
    """
    result = validate(RULE, dq_dir({}))

    assert (result.validation_key, result.validation_name, result.passed) == (
        8,
        "enforce_data_quality_checks",
        True,
    )


@pytest.mark.parametrize(
    "changes",
    [
        pytest.param({f"{GROUP}.run_type": "POST_LOAD"}, id="post_load"),
        pytest.param({f"{GROUP}.dependency_datasets": None}, id="dependencies_null"),
        pytest.param({f"{GROUP}.dependency_datasets": ""}, id="dependencies_blank"),
        pytest.param({f"{GROUP}.dependency_datasets": []}, id="dependencies_empty"),
        pytest.param({f"{GROUP}.dependency_datasets": ["raw.customers"]}, id="dependencies"),
        pytest.param({CHECK: {"name": "duplicate_check", "threshold": 0}}, id="duplicate"),
        pytest.param({CHECK: {"name": "not_blank_check", "threshold": 0.99}}, id="not_blank"),
        pytest.param({CHECK: {"name": " null_check "}}, id="name_with_spaces"),
        pytest.param({CHECK: RANGE_CHECK}, id="range"),
        pytest.param({CHECK: DATE_RANGE_CHECK}, id="date_range"),
        pytest.param({CHECK: CUSTOM_CHECK}, id="custom"),
        pytest.param({CHECK: {**CUSTOM_CHECK, "threshold": 0.1}}, id="custom_threshold"),
    ],
)
def test_valid_checks_pass(
    changes: dict[str, Any],
    dq_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    Every supported check type and optional setting should pass when well formed.
    """
    assert validate(RULE, dq_dir(changes)).passed


def test_several_groups_with_different_identifiers_pass(
    make_hf_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    A feed may have several check groups, as long as their identifiers differ.
    """
    feed = valid_feed()
    second = dict(feed["data_quality_checks"][0], check_group_identifier="orders_dq_2")
    feed["data_quality_checks"].append(second)

    assert validate(RULE, make_hf_dir({"orders/orders.yml": feed})).passed


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        pytest.param({"data_quality_checks": DELETE}, VE.DATA_QUALITY_CHECKS_MISSING, id="missing"),
        pytest.param({"data_quality_checks": []}, VE.DATA_QUALITY_CHECKS_INVALID, id="empty"),
        pytest.param(
            {"data_quality_checks": {"a": 1}}, VE.DATA_QUALITY_CHECKS_INVALID, id="mapping"
        ),
        pytest.param({GROUP: "null_check"}, VE.DATA_QUALITY_CHECK_GROUP_INVALID, id="group_str"),
        pytest.param(
            {f"{GROUP}.check_group_identifier": DELETE},
            VE.DATA_QUALITY_CHECK_GROUP_IDENTIFIER_MISSING,
            id="identifier_missing",
        ),
        pytest.param(
            {f"{GROUP}.check_group_identifier": " "},
            VE.DATA_QUALITY_CHECK_GROUP_IDENTIFIER_INVALID,
            id="identifier_blank",
        ),
        pytest.param(
            {f"{GROUP}.description": DELETE},
            VE.DATA_QUALITY_CHECK_DESCRIPTION_MISSING,
            id="description_missing",
        ),
        pytest.param(
            {f"{GROUP}.description": 3},
            VE.DATA_QUALITY_CHECK_DESCRIPTION_INVALID,
            id="description_number",
        ),
        pytest.param(
            {f"{GROUP}.run_type": DELETE},
            VE.DATA_QUALITY_CHECK_RUN_TYPE_MISSING,
            id="run_type_missing",
        ),
        pytest.param(
            {f"{GROUP}.run_type": "pre_load"},
            VE.DATA_QUALITY_CHECK_RUN_TYPE_INVALID,
            id="run_type_lowercase",
        ),
        pytest.param(
            {f"{GROUP}.run_type": None},
            VE.DATA_QUALITY_CHECK_RUN_TYPE_INVALID,
            id="run_type_null",
        ),
        pytest.param(
            {f"{GROUP}.dependency_datasets": "raw.customers"},
            VE.DATA_QUALITY_DEPENDENCY_DATASETS_INVALID,
            id="dependencies_string",
        ),
        pytest.param(
            {f"{GROUP}.dependency_datasets": ["raw.customers", " "]},
            VE.DATA_QUALITY_DEPENDENCY_DATASETS_INVALID,
            id="dependencies_blank_item",
        ),
        pytest.param(
            {f"{GROUP}.column": DELETE}, VE.DATA_QUALITY_CHECK_COLUMN_MISSING, id="column_missing"
        ),
        pytest.param(
            {f"{GROUP}.column": ""}, VE.DATA_QUALITY_CHECK_COLUMN_INVALID, id="column_blank"
        ),
        pytest.param(
            {f"{GROUP}.checks": DELETE}, VE.DATA_QUALITY_CHECKS_LIST_MISSING, id="checks_missing"
        ),
        pytest.param(
            {f"{GROUP}.checks": []}, VE.DATA_QUALITY_CHECKS_LIST_INVALID, id="checks_empty"
        ),
        pytest.param({CHECK: "null_check"}, VE.DATA_QUALITY_CHECK_INVALID, id="check_string"),
        pytest.param({CHECK: {}}, VE.DATA_QUALITY_CHECK_NAME_MISSING, id="name_missing"),
        pytest.param(
            {CHECK: {"name": "nul_check"}}, VE.DATA_QUALITY_CHECK_NAME_INVALID, id="name_typo"
        ),
        pytest.param({CHECK: {"name": 5}}, VE.DATA_QUALITY_CHECK_NAME_INVALID, id="name_number"),
        pytest.param(
            {CHECK: {"name": "null_check", "column": "id"}},
            VE.DATA_QUALITY_CHECK_PARAMETER_INVALID,
            id="unknown_parameter",
        ),
        pytest.param(
            {CHECK: {"name": "null_check", "threshold": 1}},
            VE.DATA_QUALITY_THRESHOLD_OUT_OF_RANGE,
            id="threshold_one",
        ),
        pytest.param(
            {CHECK: {"name": "null_check", "threshold": -0.1}},
            VE.DATA_QUALITY_THRESHOLD_OUT_OF_RANGE,
            id="threshold_negative",
        ),
        pytest.param(
            {CHECK: {"name": "null_check", "threshold": "0.1"}},
            VE.DATA_QUALITY_THRESHOLD_INVALID,
            id="threshold_string",
        ),
        pytest.param(
            {CHECK: {"name": "null_check", "threshold": True}},
            VE.DATA_QUALITY_THRESHOLD_INVALID,
            id="threshold_bool",
        ),
        pytest.param(
            {CHECK: {"name": "range_check"}}, VE.DATA_QUALITY_RANGE_MISSING, id="range_missing"
        ),
        pytest.param(
            {CHECK: {"name": "range_check", "range": [0, 1]}},
            VE.DATA_QUALITY_RANGE_INVALID,
            id="range_list",
        ),
        pytest.param(
            {CHECK: {"name": "range_check", "range": {"to_exc": "1"}}},
            VE.DATA_QUALITY_RANGE_FROM_INC_MISSING,
            id="from_inc_missing",
        ),
        pytest.param(
            {CHECK: {"name": "range_check", "range": {"from_inc": "0"}}},
            VE.DATA_QUALITY_RANGE_TO_EXC_MISSING,
            id="to_exc_missing",
        ),
        pytest.param(
            {CHECK: {"name": "range_check", "range": {**RANGE_CHECK["range"], "step": "1"}}},
            VE.DATA_QUALITY_CHECK_PARAMETER_INVALID,
            id="range_unknown_parameter",
        ),
        pytest.param(
            {CHECK: {"name": "range_check", "range": {"from_inc": "2026-01-01", "to_exc": "x"}}},
            VE.DATA_QUALITY_RANGE_TIMESTAMP_FORMAT_MISSING,
            id="date_range_without_format",
        ),
        pytest.param(
            {CHECK: CUSTOM_CHECK, f"{CHECK}.sql_query_fail_dataset": DELETE},
            VE.DATA_QUALITY_CUSTOM_SQL_QUERY_FAIL_DATASET_MISSING,
            id="custom_fail_sql_missing",
        ),
        pytest.param(
            {CHECK: {**CUSTOM_CHECK, "sql_query_full_dataset": " "}},
            VE.DATA_QUALITY_CUSTOM_SQL_QUERY_FULL_DATASET_INVALID,
            id="custom_full_sql_blank",
        ),
    ],
)
def test_invalid_checks_are_rejected(
    changes: dict[str, Any],
    expected: Any,
    dq_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    Each invalid data quality setting should be rejected with its own error.
    """
    rejects(RULE, dq_dir(changes), expected)


def test_duplicate_group_identifier_is_rejected(
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    check_group_identifier must be unique within a feed.
    """
    feed = valid_feed()
    feed["data_quality_checks"].append(dict(feed["data_quality_checks"][0]))

    rejects(
        RULE,
        make_hf_dir({"orders/orders.yml": feed}),
        VE.DATA_QUALITY_CHECK_GROUP_IDENTIFIER_DUPLICATE,
    )


def test_numeric_range_bounds_are_accepted(
    dq_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    The range check compares numbers (it requires from_inc and to_exc to be the same
    type), so plain YAML numbers should pass validation.
    """
    from handuflow.platform.exceptions.domains.validation import ValidationError

    check = {"name": "range_check", "range": {"from_inc": 0, "to_exc": 100}}

    try:
        validate(RULE, dq_dir({CHECK: check}))
    except ValidationError as exc:
        pytest.fail(f"range from_inc: 0, to_exc: 100 was rejected: {exc.code} '{exc.message}'")
