"""Stage 2, rule 6: EnforceFeedSpecs checks feed_specs in every feed file."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hf_validation_helpers import DELETE, valid_feed, with_changes
from pyspark.sql.types import StructType

from handuflow.platform.exceptions.errors.validation import ValidationErrors as VE
from handuflow.platform.validation.validations.enforce_feed_specs import (
    VALID_SCHEMA_TYPES,
    EnforceFeedSpecs,
)

RULE = EnforceFeedSpecs()


def _field(**changes: Any) -> dict[str, Any]:
    field = {"name": "id", "type": "long", "nullable": False, "metadata": {}}
    for key, value in changes.items():
        if value is DELETE:
            field.pop(key)
        else:
            field[key] = value
    return field


FULL_SPECS = {
    "primary_key": "id",
    "composite_key": ["id", "event_ts"],
    "partition_columns": ["event_date"],
    "custom_selection": {"enabled": True, "sql_file": "orders.sql"},
    "optimize_command": {
        "enabled": True,
        "where": {"event_ts": "2026-07-01 00:00:00.000+05:30"},
        "zorder_by": ["name", "age"],
    },
    "enforce_schema": {
        "type": "struct",
        "fields": [_field(), _field(name="price", type="decimal(10,2)", nullable=True)],
    },
}


@pytest.fixture
def specs_dir(make_hf_dir: Callable[..., Path]) -> Callable[..., Path]:
    """Return a factory for a directory whose one feed has the given feed_specs changes."""

    def _specs_dir(changes: dict[str, Any], base: dict[str, Any] | None = None) -> Path:
        feed = valid_feed(feed_specs=base or {"primary_key": "id"})
        return make_hf_dir({"orders/orders.yml": with_changes(feed, changes)})

    return _specs_dir


def test_minimal_specs_pass(
    specs_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    primary_key alone is a complete feed_specs.
    """
    result = validate(RULE, specs_dir({}))

    assert (result.validation_key, result.validation_name, result.passed) == (
        7,
        "enforce_feed_specs",
        True,
    )


def test_every_optional_section_filled_in_passes(
    specs_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    All optional sections, filled in correctly, should pass together.
    """
    assert validate(RULE, specs_dir({}, base=FULL_SPECS)).passed


@pytest.mark.parametrize(
    "changes",
    [
        pytest.param({"feed_specs.custom_selection": {"enabled": False}}, id="selection_off"),
        pytest.param({"feed_specs.optimize_command": {"enabled": False}}, id="optimize_off"),
        pytest.param({"feed_specs.enforce_schema.fields.0.metadata": {"c": 1}}, id="metadata"),
    ],
)
def test_other_valid_forms_pass(
    changes: dict[str, Any],
    specs_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    Disabled sections need no further keys, and metadata may hold anything.
    """
    assert validate(RULE, specs_dir(changes, base=FULL_SPECS)).passed


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        pytest.param({"feed_specs": DELETE}, VE.FEED_SPECS_MISSING, id="missing"),
        pytest.param({"feed_specs": ["id"]}, VE.FEED_SPECS_INVALID, id="not_mapping"),
        pytest.param(
            {"feed_specs.primary_key": DELETE}, VE.FEED_SPECS_PRIMARY_KEY_MISSING, id="pk_missing"
        ),
        pytest.param(
            {"feed_specs.primary_key": " "}, VE.FEED_SPECS_PRIMARY_KEY_MISSING, id="pk_blank"
        ),
        pytest.param(
            {"feed_specs.primary_key": ["id"]}, VE.FEED_SPECS_PRIMARY_KEY_MISSING, id="pk_list"
        ),
        pytest.param(
            {"feed_specs.composite_key": []}, VE.FEED_SPECS_COLUMN_LIST_INVALID, id="ck_empty"
        ),
        pytest.param(
            {"feed_specs.composite_key": "id"}, VE.FEED_SPECS_COLUMN_LIST_INVALID, id="ck_string"
        ),
        pytest.param(
            {"feed_specs.partition_columns": ["a", ""]},
            VE.FEED_SPECS_COLUMN_LIST_INVALID,
            id="partition_blank_item",
        ),
        pytest.param(
            {"feed_specs.optimize_command": ["x"]},
            VE.FEED_SPECS_OPTIMIZE_COMMAND_INVALID,
            id="optimize_not_mapping",
        ),
        pytest.param(
            {"feed_specs.optimize_command.enabled": DELETE},
            VE.FEED_SPECS_OPTIMIZE_ENABLED_INVALID,
            id="optimize_enabled_missing",
        ),
        pytest.param(
            {"feed_specs.optimize_command.enabled": "yes"},
            VE.FEED_SPECS_OPTIMIZE_ENABLED_INVALID,
            id="optimize_enabled_string",
        ),
        pytest.param(
            {"feed_specs.optimize_command.where": {}},
            VE.FEED_SPECS_OPTIMIZE_WHERE_INVALID,
            id="where_empty",
        ),
        pytest.param(
            {"feed_specs.optimize_command.where": ["event_ts"]},
            VE.FEED_SPECS_OPTIMIZE_WHERE_INVALID,
            id="where_list",
        ),
        pytest.param(
            {"feed_specs.optimize_command.where": {" ": "x"}},
            VE.FEED_SPECS_OPTIMIZE_WHERE_INVALID,
            id="where_blank_column",
        ),
        pytest.param(
            {"feed_specs.optimize_command.where": {2026: "x"}},
            VE.FEED_SPECS_OPTIMIZE_WHERE_INVALID,
            id="where_number_column",
        ),
        pytest.param(
            {"feed_specs.optimize_command.zorder_by": []},
            VE.FEED_SPECS_ZORDER_BY_INVALID,
            id="zorder_empty",
        ),
        pytest.param(
            {"feed_specs.optimize_command.zorder_by": "name"},
            VE.FEED_SPECS_ZORDER_BY_INVALID,
            id="zorder_string",
        ),
        pytest.param(
            {"feed_specs.custom_selection": True},
            VE.FEED_SPECS_CUSTOM_SELECTION_INVALID,
            id="selection_not_mapping",
        ),
        pytest.param(
            {"feed_specs.custom_selection.enabled": DELETE},
            VE.FEED_SPECS_CUSTOM_SELECTION_ENABLED_INVALID,
            id="selection_enabled_missing",
        ),
        pytest.param(
            {"feed_specs.custom_selection.enabled": 1},
            VE.FEED_SPECS_CUSTOM_SELECTION_ENABLED_INVALID,
            id="selection_enabled_number",
        ),
        pytest.param(
            {"feed_specs.custom_selection.sql_file": DELETE},
            VE.FEED_SPECS_CUSTOM_SELECTION_SQL_FILE_MISSING,
            id="selection_sql_missing",
        ),
        pytest.param(
            {"feed_specs.enforce_schema": "struct"},
            VE.FEED_SPECS_ENFORCE_SCHEMA_INVALID,
            id="schema_not_mapping",
        ),
        pytest.param(
            {"feed_specs.enforce_schema.type": "array"},
            VE.FEED_SPECS_ENFORCE_SCHEMA_TYPE_INVALID,
            id="schema_type_not_struct",
        ),
        pytest.param(
            {"feed_specs.enforce_schema.fields": []},
            VE.FEED_SPECS_ENFORCE_SCHEMA_FIELDS_INVALID,
            id="schema_no_fields",
        ),
        pytest.param(
            {"feed_specs.enforce_schema.fields.0": "id long"},
            VE.FEED_SPECS_SCHEMA_FIELD_INVALID,
            id="field_not_mapping",
        ),
        pytest.param(
            {"feed_specs.enforce_schema.fields.0.name": DELETE},
            VE.FEED_SPECS_SCHEMA_FIELD_NAME_MISSING,
            id="field_name_missing",
        ),
        pytest.param(
            {"feed_specs.enforce_schema.fields.0.type": "varchar"},
            VE.FEED_SPECS_SCHEMA_FIELD_TYPE_INVALID,
            id="field_type_unknown",
        ),
        pytest.param(
            {"feed_specs.enforce_schema.fields.0.type": "decimal(10)"},
            VE.FEED_SPECS_SCHEMA_FIELD_TYPE_INVALID,
            id="field_decimal_no_scale",
        ),
        pytest.param(
            {"feed_specs.enforce_schema.fields.0.nullable": "no"},
            VE.FEED_SPECS_SCHEMA_FIELD_NULLABLE_INVALID,
            id="field_nullable_string",
        ),
        pytest.param(
            {"feed_specs.enforce_schema.fields.0.metadata": DELETE},
            VE.FEED_SPECS_SCHEMA_FIELD_METADATA_INVALID,
            id="field_metadata_missing",
        ),
    ],
)
def test_invalid_specs_are_rejected(
    changes: dict[str, Any],
    expected: Any,
    specs_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    Each invalid feed_specs value should be rejected with its own error.
    """
    rejects(RULE, specs_dir(changes, base=FULL_SPECS), expected)


@pytest.mark.parametrize("schema_type", sorted(VALID_SCHEMA_TYPES) + ["decimal(10,2)"])
def test_accepted_schema_types_can_be_read_by_spark(schema_type: str) -> None:
    """
    The loader builds the schema with StructType.fromJson, so every type that passes
    validation must be one Spark can parse.
    """
    schema = {"type": "struct", "fields": [_field(type=schema_type)]}

    try:
        StructType.fromJson(schema)
    except Exception as exc:  # noqa: BLE001 - any parse failure is the finding
        pytest.fail(
            f"type '{schema_type}' passes validation but Spark cannot parse it: "
            f"{type(exc).__name__}"
        )
