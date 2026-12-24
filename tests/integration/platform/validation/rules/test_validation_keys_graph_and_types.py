"""Regressions for QA defects C06, C07, C09 and NEW-validation-1..4 (round 2).

- C06: depends_on cycles are rejected by EnforceFeedMeta (HF-VALIDATION-112), and
  the message shows the cycle.
- C07: [STAGING_LAYER] values are validated (HF-VALIDATION-109/110) and config.ini
  is decoded as utf-8-sig by validation, as by the configurator.
- C09: a key that is not part of its section is rejected (HF-VALIDATION-111).
- NEW-validation-1: a YAML mapping with the same key twice is invalid YAML (065).
- NEW-validation-2: target names the session catalog cannot create (113).
- NEW-validation-3: decimal(p,s) needs 1 <= p <= 38 and 0 <= s <= p (055).
- NEW-validation-4: enforce_schema field names are unique, ignoring case (114).
"""

from __future__ import annotations

import codecs
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hf_validation_helpers import render_config, valid_feed

from handuflow.platform.configurator import ConfigurationContext
from handuflow.platform.exceptions.domains.validation import ValidationError
from handuflow.platform.exceptions.errors.validation import ValidationErrors as VE
from handuflow.platform.validation import Validation
from handuflow.platform.validation.validations.enforce_data_quality_checks import (
    EnforceDataQualityChecks,
)
from handuflow.platform.validation.validations.enforce_feed_meta import EnforceFeedMeta
from handuflow.platform.validation.validations.enforce_feed_specs import EnforceFeedSpecs
from handuflow.platform.validation.validations.enforce_HFdir_structure import (
    EnforceHFDirStructure,
)
from handuflow.platform.validation.validations.enforce_load_details import EnforceLoadDetails
from handuflow.platform.validation.validations.enforce_master_config import (
    EnforceMasterConfig,
)
from handuflow.platform.validation.validations.enforce_source_and_target import (
    EnforceSourceAndTarget,
)

FEED_META = EnforceFeedMeta()
LOAD_DETAILS = EnforceLoadDetails()
SOURCE_AND_TARGET = EnforceSourceAndTarget()
FEED_SPECS = EnforceFeedSpecs()
DATA_QUALITY = EnforceDataQualityChecks()
MASTER_CONFIG = EnforceMasterConfig()
HF_DIR = EnforceHFDirStructure()


def _raised(
    rule: Validation,
    context: ConfigurationContext,
) -> ValidationError:
    with pytest.raises(ValidationError) as exc_info:
        rule.validate(context)
    return exc_info.value


def _feeds(graph: dict[str, list[str]]) -> dict[str, Any]:
    """One feed file per id, each with its own target and check group."""

    return {
        f"sales/{feed_id}.yml": valid_feed(
            **{
                "feed_meta.unique_identifier": feed_id,
                "feed_meta.depends_on": deps,
                "target.name": f"{feed_id}_tgt",
                "data_quality_checks.0.check_group_identifier": f"{feed_id}_dq",
            }
        )
        for feed_id, deps in graph.items()
    }


# ------------------------------------------------------------------------- C06 cycles


@pytest.mark.parametrize(
    ("graph", "path"),
    [
        pytest.param({"feed_a": ["feed_a"]}, "feed_a -> feed_a", id="self"),
        pytest.param(
            {"feed_a": ["feed_b"], "feed_b": ["feed_a"]}, "feed_a -> feed_b -> feed_a", id="two"
        ),
        pytest.param(
            {"feed_a": ["feed_b"], "feed_b": ["feed_c"], "feed_c": ["feed_a"]},
            "feed_a -> feed_b -> feed_c -> feed_a",
            id="three",
        ),
        pytest.param(
            {"good": [], "feed_a": ["good", "feed_b"], "feed_b": ["feed_a"]},
            "feed_a -> feed_b -> feed_a",
            id="behind_a_valid_dependency",
        ),
    ],
)
def test_depends_on_cycle_is_rejected_with_its_path(
    graph: dict[str, list[str]],
    path: str,
    make_hf_dir: Callable[..., Path],
    configure: Callable[[Path], ConfigurationContext],
) -> None:
    """A cycle is HF-VALIDATION-112 and its message shows the feeds of the cycle."""

    error = _raised(FEED_META, configure(make_hf_dir(_feeds(graph))))

    assert error.error is VE.FEED_META_DEPENDS_ON_CYCLE
    assert error.code == "HF-VALIDATION-112"
    assert f"Cycle: {path}." in error.message
    assert path in str(error)
    assert error.to_dict()["message"] == error.message
    assert error.context["cycle"] == path.split(" -> ")


def test_acyclic_diamond_passes(
    make_hf_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """Two feeds may share a dependency: a -> b, a -> c, b -> d, c -> d is no cycle."""

    graph = {"a": ["b", "c"], "b": ["d"], "c": ["d"], "d": []}

    assert validate(FEED_META, make_hf_dir(_feeds(graph))).passed


def test_unknown_dependency_is_reported_before_a_cycle(
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """HF-VALIDATION-101 keeps its precedence over the cycle check."""

    graph = {"feed_a": ["feed_b", "nope"], "feed_b": ["feed_a"]}

    rejects(FEED_META, make_hf_dir(_feeds(graph)), VE.FEED_META_DEPENDS_ON_UNKNOWN)


# ----------------------------------------------------------------------- C09 keys

FULL_FEED_CHANGES: dict[str, Any] = {
    "feed_meta.pipeline": "nightly",
    "feed_meta.depends_on": [],
    "feed_specs.composite_key": ["id", "line"],
    "feed_specs.partition_columns": ["day"],
    "feed_specs.optimize_command": {
        "enabled": True,
        "where": {"any_column_name": "2026-01-01"},
        "zorder_by": ["id"],
    },
    "feed_specs.custom_selection": {"enabled": False, "sql_file": "sql/x.sql"},
    "feed_specs.enforce_schema": {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "long", "nullable": False, "metadata": {"any": "thing"}},
        ],
    },
    "data_quality_checks.0.dependency_datasets": [],
}

ALL_RULES = (FEED_META, LOAD_DETAILS, SOURCE_AND_TARGET, FEED_SPECS, DATA_QUALITY)


def test_every_documented_key_is_accepted(
    make_hf_dir: Callable[..., Path],
    configure: Callable[[Path], ConfigurationContext],
) -> None:
    """Every key of CONFIGURATION.md passes; where and metadata keys are free."""

    context = configure(make_hf_dir({"sales/orders.yml": valid_feed(**FULL_FEED_CHANGES)}))

    for rule in ALL_RULES:
        assert rule.validate(context).passed, rule.name


@pytest.mark.parametrize(
    ("rule", "path", "value", "key", "hint"),
    [
        pytest.param(FEED_META, "extra_section", {}, "extra_section", None, id="top_level"),
        pytest.param(
            FEED_META, "feed_meta.depend_on", ["x"], "feed_meta.depend_on", "depends_on", id="fm"
        ),
        pytest.param(
            LOAD_DETAILS, "load_details.mode", "x", "load_details.mode", None, id="load_details"
        ),
        pytest.param(
            SOURCE_AND_TARGET,
            "target.catalogue",
            "spark_catalog",
            "target.catalogue",
            "catalog",
            id="target",
        ),
        pytest.param(SOURCE_AND_TARGET, "source.alias", "s", "source.alias", None, id="source"),
        pytest.param(
            FEED_SPECS,
            "feed_specs.parition_columns",
            ["day"],
            "feed_specs.parition_columns",
            "partition_columns",
            id="feed_specs",
        ),
        pytest.param(
            FEED_SPECS,
            "feed_specs.optimize_command",
            {"enabled": True, "zorder": ["id"]},
            "feed_specs.optimize_command.zorder",
            "zorder_by",
            id="optimize_command",
        ),
        pytest.param(
            FEED_SPECS,
            "feed_specs.custom_selection",
            {"enabled": False, "sqlfile": "x.sql"},
            "feed_specs.custom_selection.sqlfile",
            "sql_file",
            id="custom_selection",
        ),
        pytest.param(
            FEED_SPECS,
            "feed_specs.enforce_schema",
            {
                "type": "struct",
                "strict": True,
                "fields": [{"name": "id", "type": "long", "nullable": True, "metadata": {}}],
            },
            "feed_specs.enforce_schema.strict",
            None,
            id="enforce_schema",
        ),
        pytest.param(
            FEED_SPECS,
            "feed_specs.enforce_schema",
            {
                "type": "struct",
                "fields": [
                    {"name": "id", "type": "long", "nullable": True, "metadata": {}, "nulable": 1}
                ],
            },
            "feed_specs.enforce_schema.fields[id].nulable",
            "nullable",
            id="schema_field",
        ),
        pytest.param(
            DATA_QUALITY,
            "data_quality_checks.0.treshold",
            0.1,
            "data_quality_checks[orders_dq].treshold",
            None,
            id="check_group",
        ),
    ],
)
def test_unknown_key_is_rejected_and_named(
    rule: Validation,
    path: str,
    value: Any,
    key: str,
    hint: str | None,
    make_hf_dir: Callable[..., Path],
    configure: Callable[[Path], ConfigurationContext],
) -> None:
    """A key outside its section is HF-VALIDATION-111; the message names it (and a hint)."""

    error = _raised(rule, configure(make_hf_dir({"sales/orders.yml": valid_feed(**{path: value})})))

    assert error.error is VE.FEED_CONFIGURATION_UNKNOWN_KEY
    assert error.context["key"] == key
    assert f"Unknown key '{key}'" in error.message
    assert "orders.yml" in error.message
    if hint is not None:
        assert f"Did you mean '{hint}'?" in error.message


def test_missing_required_key_keeps_its_own_error(
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """A misspelled required key is still reported as missing (025), not as unknown."""

    feed = valid_feed()
    feed["feed_meta"]["unique_identifer"] = feed["feed_meta"].pop("unique_identifier")

    rejects(
        FEED_META, make_hf_dir({"sales/orders.yml": feed}), VE.FEED_META_UNIQUE_IDENTIFIER_MISSING
    )


# ------------------------------------------------------------- NEW-validation-1 YAML

_VALID_TEXT = """\
feed_meta: {unique_identifier: orders, vacuum_hours: 168}
load_details: {type: FULL_LOAD}
source: &src {catalog: spark_catalog, namespace: [raw], name: orders, format: delta}
target:
  <<: *src
  namespace: [curated]
feed_specs: {primary_key: id}
data_quality_checks:
  - {check_group_identifier: g, description: d, run_type: PRE_LOAD, column: id,
     checks: [{name: null_check}]}
"""


def test_merge_key_may_be_overridden(
    make_hf_dir: Callable[..., Path],
    configure: Callable[[Path], ConfigurationContext],
) -> None:
    """Keys merged in with ``<<`` may be overridden by the mapping's own keys."""

    context = configure(make_hf_dir({"sales/orders.yml": _VALID_TEXT}))

    for rule in ALL_RULES:
        assert rule.validate(context).passed, rule.name


@pytest.mark.parametrize(
    "text",
    [
        pytest.param(_VALID_TEXT + "feed_specs: {primary_key: other}\n", id="top_level"),
        pytest.param(
            _VALID_TEXT.replace("vacuum_hours: 168}", "vacuum_hours: 168, vacuum_hours: 200}"),
            id="nested_flow_mapping",
        ),
        pytest.param(
            _VALID_TEXT.replace("  namespace: [curated]\n", "  name: a\n  name: b\n"),
            id="nested_block_mapping",
        ),
    ],
)
def test_duplicate_mapping_key_is_invalid_yaml(
    text: str,
    make_hf_dir: Callable[..., Path],
    configure: Callable[[Path], ConfigurationContext],
) -> None:
    """Every feed rule rejects a mapping with one key twice as invalid YAML (065)."""

    context = configure(make_hf_dir({"sales/orders.yml": text}))

    for rule in ALL_RULES:
        assert _raised(rule, context).error is VE.FEED_CONFIGURATION_INVALID_YML, rule.name


# ------------------------------------------------------- NEW-validation-2 target names


@pytest.mark.parametrize(
    ("changes", "staging_catalog", "passes"),
    [
        pytest.param({"target.name": "orders_2026"}, "spark_catalog", True, id="word_chars"),
        pytest.param({"target.name": "`Orders`"}, "spark_catalog", True, id="backticks"),
        pytest.param({"target.name": "a.b"}, "spark_catalog", False, id="dot"),
        pytest.param({"target.name": "a-b"}, "spark_catalog", False, id="hyphen"),
        pytest.param({"target.name": "a b!"}, "spark_catalog", False, id="space_bang"),
        pytest.param({"target.name": "ordrés"}, "spark_catalog", False, id="non_ascii"),
        pytest.param({"target.namespace": ["bad schema"]}, "spark_catalog", False, id="ns"),
        pytest.param(
            {"target.catalog": None, "target.namespace": ["a-b"]}, "", False, id="current_cat"
        ),
        # Another catalog: its namespace is not checked, but the name is part of the
        # staging table's name, which is in the session catalog here.
        pytest.param(
            {"target.catalog": "unity", "target.namespace": ["my-schema"]},
            "spark_catalog",
            True,
            id="other_catalog_namespace",
        ),
        pytest.param(
            {"target.catalog": "unity", "target.name": "my-table"},
            "spark_catalog",
            False,
            id="other_catalog_name_staged_in_session",
        ),
        pytest.param(
            {"target.catalog": "unity", "target.name": "my-table"},
            "unity",
            True,
            id="other_catalog_staged_elsewhere",
        ),
    ],
)
def test_target_names_the_session_catalog_cannot_create_are_rejected(
    changes: dict[str, Any],
    staging_catalog: str,
    passes: bool,
    make_hf_dir: Callable[..., Path],
    configure: Callable[[Path], ConfigurationContext],
) -> None:
    """Session-catalog targets (and staging names) need ASCII letters, digits, ``_``."""

    hf_dir = make_hf_dir(
        {"sales/orders.yml": valid_feed(**changes)},
        config_overrides={"STAGING_LAYER": {"catalog": staging_catalog}},
    )
    context = configure(hf_dir)

    if passes:
        assert SOURCE_AND_TARGET.validate(context).passed
    else:
        assert _raised(SOURCE_AND_TARGET, context).error is VE.TARGET_NAME_INVALID


# ------------------------------------------------------- NEW-validation-3 and -4 schema


def _schema(*fields: tuple[str, str]) -> dict[str, Any]:
    return {
        "feed_specs.enforce_schema": {
            "type": "struct",
            "fields": [
                {"name": name, "type": type_, "nullable": True, "metadata": {}}
                for name, type_ in fields
            ],
        }
    }


@pytest.mark.parametrize(
    ("decimal_type", "passes"),
    [
        ("decimal(1,0)", True),
        ("decimal(38,0)", True),
        ("decimal(38,38)", True),
        ("decimal(18,2)", True),
        ("decimal(0,0)", False),
        ("decimal(39,0)", False),
        ("decimal(40,2)", False),
        ("decimal(5,6)", False),
    ],
)
def test_decimal_bounds(
    decimal_type: str,
    passes: bool,
    make_hf_dir: Callable[..., Path],
    configure: Callable[[Path], ConfigurationContext],
) -> None:
    """decimal(p,s) is a Spark type only for 1 <= p <= 38 and 0 <= s <= p (else 055)."""

    context = configure(
        make_hf_dir({"sales/orders.yml": valid_feed(**_schema(("id", decimal_type)))})
    )

    if passes:
        assert FEED_SPECS.validate(context).passed
    else:
        assert _raised(FEED_SPECS, context).error is VE.FEED_SPECS_SCHEMA_FIELD_TYPE_INVALID


@pytest.mark.parametrize("second", ["id", "ID", " id "])
def test_duplicate_schema_field_name_is_rejected(
    second: str,
    make_hf_dir: Callable[..., Path],
    configure: Callable[[Path], ConfigurationContext],
) -> None:
    """Field names are compared case-insensitively, as Spark resolves columns (114)."""

    feed = valid_feed(**_schema(("id", "integer"), (second, "string")))
    error = _raised(FEED_SPECS, configure(make_hf_dir({"sales/orders.yml": feed})))

    assert error.error is VE.FEED_SPECS_SCHEMA_FIELD_NAME_DUPLICATE
    assert f"'{second.strip()}'" in error.message


# ----------------------------------------------------------------- C07 config.ini


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({"format": ""}, id="blank_format"),
        pytest.param({"format": "   "}, id="spaces_format"),
    ],
)
def test_blank_staging_layer_value_is_rejected(
    overrides: dict[str, str],
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """A blank STAGING_LAYER format is HF-VALIDATION-110 (the configurator accepts it)."""

    hf_dir = make_hf_dir(config_overrides={"STAGING_LAYER": overrides})

    rejects(MASTER_CONFIG, hf_dir, VE.CONFIGURATION_STAGING_LAYER_VALUE_INVALID)


def test_blank_optional_staging_layer_values_pass(
    make_hf_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """catalog, table_prefix and table_suffix may be blank."""

    hf_dir = make_hf_dir(
        config_overrides={"STAGING_LAYER": {"catalog": "", "table_prefix": "", "table_suffix": ""}}
    )

    assert validate(MASTER_CONFIG, hf_dir).passed


@pytest.mark.parametrize(
    ("drop", "expected"),
    [
        pytest.param(None, VE.CONFIGURATION_STAGING_LAYER_MISSING, id="section"),
        pytest.param("format", VE.CONFIGURATION_STAGING_LAYER_VALUE_INVALID, id="format"),
        pytest.param("table_suffix", VE.CONFIGURATION_STAGING_LAYER_VALUE_INVALID, id="suffix"),
    ],
)
def test_missing_staging_layer_section_or_key_is_rejected(
    drop: str | None,
    expected: Any,
    make_hf_dir: Callable[..., Path],
    configure: Callable[[Path], ConfigurationContext],
    rejects: Callable[..., None],
) -> None:
    """Removed after configure() ran (the configurator itself needs every key)."""

    hf_dir = make_hf_dir()
    context = configure(hf_dir)
    config = hf_dir / "config.ini"
    lines = config.read_text(encoding="utf-8").splitlines()
    if drop is None:
        start = lines.index("[STAGING_LAYER]")
        end = lines.index("[LOGGING]")
        lines = lines[:start] + lines[end:]
    else:
        lines = [line for line in lines if not line.startswith(f"{drop}=")]
    config.write_text("\n".join(lines) + "\n", encoding="utf-8")

    rejects(MASTER_CONFIG, context, expected)


def test_config_ini_with_byte_order_mark_passes_validation(
    make_hf_dir: Callable[..., Path],
    system_name: str,
    configure: Callable[[Path], ConfigurationContext],
) -> None:
    """Validation decodes config.ini as utf-8-sig, like SystemConfigurator."""

    hf_dir = make_hf_dir()
    (hf_dir / "config.ini").write_bytes(
        codecs.BOM_UTF8 + render_config(system_name, None).encode("utf-8")
    )
    context = configure(hf_dir)

    assert MASTER_CONFIG.validate(context).passed
    assert HF_DIR.validate(context).passed
