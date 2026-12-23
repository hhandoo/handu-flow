"""Stage 2, rules 4 and 5: EnforceLoadDetails and EnforceSourceAndTarget.

The source/target shape these tests treat as correct is the one the loader
reads (load_manager.py builds Address(catalog, tuple(namespace), name, format))
and the shipped sandbox uses: namespace is a list, catalog may be empty.
"""

from __future__ import annotations

import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hf_validation_helpers import DELETE, valid_feed

from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.platform.exceptions.errors.validation import ValidationErrors as VE
from handuflow.platform.validation.validations.enforce_load_details import (
    LOAD_TYPES,
    EnforceLoadDetails,
)
from handuflow.platform.validation.validations.enforce_source_and_target import (
    EnforceSourceAndTarget,
)

LOAD_RULE = EnforceLoadDetails()
SANDBOX_DIR = Path(__file__).parents[5] / "examples" / "handuflow_dir"
ADDRESS_RULE = EnforceSourceAndTarget()


@pytest.fixture
def feed_dir(make_hf_dir: Callable[..., Path]) -> Callable[..., Path]:
    def _feed_dir(changes: dict[str, Any]) -> Path:
        return make_hf_dir({"orders/orders.yml": valid_feed(**changes)})

    return _feed_dir


# ---------------------------------------------------------------- load_details


def test_full_load_passes(
    feed_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    load_details.type FULL_LOAD should pass.
    """
    result = validate(LOAD_RULE, feed_dir({}))

    assert (result.validation_key, result.validation_name, result.passed) == (
        5,
        "enforce_load_details",
        True,
    )


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        pytest.param({"load_details": DELETE}, VE.FEED_META_LOAD_DETAILS_MISSING, id="missing"),
        pytest.param({"load_details": "FULL_LOAD"}, VE.FEED_META_LOAD_DETAILS_INVALID, id="string"),
        pytest.param(
            {"load_details.type": DELETE}, VE.FEED_META_LOAD_DETAILS_TYPE_MISSING, id="type_missing"
        ),
        pytest.param(
            {"load_details.type": " "}, VE.FEED_META_LOAD_DETAILS_TYPE_MISSING, id="type_blank"
        ),
        pytest.param(
            {"load_details.type": 1}, VE.FEED_META_LOAD_DETAILS_TYPE_MISSING, id="type_number"
        ),
        pytest.param(
            {"load_details.type": "BULK_LOAD"},
            VE.FEED_META_LOAD_DETAILS_TYPE_INVALID,
            id="type_unknown",
        ),
    ],
)
def test_invalid_load_details_are_rejected(
    changes: dict[str, Any],
    expected: Any,
    feed_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    Each invalid load_details value should be rejected with its own error.
    """
    rejects(LOAD_RULE, feed_dir(changes), expected)


@pytest.mark.parametrize("load_type", sorted(LOAD_TYPES))
def test_accepted_load_types_can_actually_be_loaded(load_type: str) -> None:
    """
    Every load type validation accepts should have a load strategy; otherwise the
    feed passes validation and then fails during loading.
    """
    assert load_type in STRATEGIES, (
        f"{load_type} passes validation but has no load strategy (registered: {sorted(STRATEGIES)})"
    )


# ----------------------------------------------------------- source and target


def test_loader_shape_passes(
    feed_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    catalog + namespace list + name + format is the shape the loader reads.
    """
    result = validate(ADDRESS_RULE, feed_dir({}))

    assert result.passed


@pytest.mark.parametrize("catalog", [None], ids=["null"])
def test_source_without_catalog_passes(
    catalog: Any,
    feed_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    catalog is optional (Address.catalog may be None), as in the sandbox feeds.
    """
    hf_dir = feed_dir({"source.catalog": catalog, "target.catalog": catalog})

    assert validate(ADDRESS_RULE, hf_dir).passed


def test_sandbox_feeds_pass(
    tmp_path: Path,
    configure: Callable[..., Any],
) -> None:
    """
    The feeds shipped in examples/handuflow_dir should pass the source/target rule.
    """
    from handuflow.platform.exceptions.domains.validation import ValidationError

    sandbox_copy = tmp_path / "sandbox"
    shutil.copytree(SANDBOX_DIR, sandbox_copy, ignore=shutil.ignore_patterns("logs"))
    config = sandbox_copy / "config.ini"
    config.write_text(
        config.read_text(encoding="utf-8").replace(
            "system_name=HanduFLOW", "system_name=HFValSandbox"
        ),
        encoding="utf-8",
    )

    try:
        ADDRESS_RULE.validate(configure(sandbox_copy))
    except ValidationError as exc:
        pytest.fail(f"sandbox feeds fail validation: {exc.code} '{exc.message}'")


@pytest.mark.parametrize("section", ["source", "target"])
def test_missing_section_is_rejected(
    section: str,
    feed_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    source and target are both required.
    """
    expected = VE.SOURCE_MISSING if section == "source" else VE.TARGET_MISSING

    rejects(ADDRESS_RULE, feed_dir({section: DELETE}), expected)


@pytest.mark.parametrize("section", ["source", "target"])
def test_section_that_is_not_a_mapping_is_rejected(
    section: str,
    feed_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    source and target must be mappings.
    """
    expected = VE.SOURCE_INVALID if section == "source" else VE.TARGET_INVALID

    rejects(ADDRESS_RULE, feed_dir({section: ["orders"]}), expected)


@pytest.mark.parametrize("field", ["name", "format"])
@pytest.mark.parametrize("value", [DELETE, " ", 3], ids=["missing", "blank", "number"])
def test_source_name_and_format_are_required(
    field: str,
    value: Any,
    feed_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    name and format must be non-blank strings.
    """
    rejects(ADDRESS_RULE, feed_dir({f"source.{field}": value}), VE.SOURCE_FIELD_MISSING)


@pytest.mark.parametrize("field", ["name", "format"])
def test_target_name_and_format_are_required(
    field: str,
    feed_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    target needs name and format too.
    """
    rejects(ADDRESS_RULE, feed_dir({f"target.{field}": DELETE}), VE.TARGET_FIELD_MISSING)


@pytest.mark.parametrize("value", [DELETE, [], [""]], ids=["missing", "empty", "blank_part"])
def test_namespace_is_required(
    value: Any,
    feed_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    namespace must be present and every part must be non-blank.
    """
    rejects(ADDRESS_RULE, feed_dir({"source.namespace": value}), VE.SOURCE_FIELD_MISSING)


# ------------------------------------------- one table, as Spark resolves it


@pytest.mark.parametrize(
    "source",
    [
        {"catalog": "spark_catalog", "namespace": ["curated"], "name": "orders"},
        {"catalog": None, "namespace": ["CURATED"], "name": " Orders "},
        {"catalog": "  ", "namespace": ["curated"], "name": "`orders`"},
        {"catalog": None, "namespace": ["spark_catalog", "curated"], "name": "orders"},
    ],
    ids=["same", "no_catalog_other_case", "blank_catalog_backticks", "catalog_in_namespace"],
)
def test_target_that_is_the_feed_source_is_rejected(
    source: dict[str, Any],
    feed_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    Regression for QA defect C04: a feed whose target is its own source is rejected
    (HF-VALIDATION-108), whatever spelling names the table.
    """
    changes = {f"source.{key}": value for key, value in source.items()}

    rejects(ADDRESS_RULE, feed_dir(changes), VE.TARGET_IS_SOURCE)


@pytest.mark.parametrize(
    ("section", "field", "value", "expected"),
    [
        ("target", "name", "orders` --x", VE.TARGET_IDENTIFIER_INVALID),
        ("target", "namespace", ["cur`ated"], VE.TARGET_IDENTIFIER_INVALID),
        ("target", "catalog", "spark`_catalog", VE.TARGET_IDENTIFIER_INVALID),
        ("source", "name", "``", VE.SOURCE_IDENTIFIER_INVALID),
    ],
)
def test_backtick_inside_a_name_is_rejected(
    section: str,
    field: str,
    value: Any,
    expected: Any,
    feed_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    Regression for QA defect NEW-security-3: a backtick inside a name would end the
    quoted identifier early (``orders` --x`` is read as ``orders``), so it is rejected.
    """
    rejects(ADDRESS_RULE, feed_dir({f"{section}.{field}": value}), expected)


def test_name_wrapped_in_backticks_passes(
    feed_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    CONFIGURATION.md: one pair of backticks around a name is removed.
    """
    assert validate(ADDRESS_RULE, feed_dir({"target.name": "`orders_out`"})).passed


@pytest.mark.parametrize(
    "spelling",
    [
        {"catalog": None},
        {"catalog": "  "},
        {"catalog": None, "namespace": ["spark_catalog", "curated"]},
    ],
    ids=["omitted", "blank", "in_namespace"],
)
def test_one_target_with_and_without_the_default_catalog_is_one_table(
    spelling: dict[str, Any],
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    Regression for QA defect C02: without a catalog a table is in the session's current
    catalog (spark_catalog here), so these spellings name the target of feed a.
    """
    other = {f"target.{key}": value for key, value in spelling.items()}
    hf_dir = make_hf_dir(
        {
            "a/a.yml": valid_feed(),
            "b/b.yml": valid_feed(
                **{"feed_meta.unique_identifier": "b", "source.name": "other", **other}
            ),
        }
    )

    rejects(ADDRESS_RULE, hf_dir, VE.TARGET_WRITTEN_BY_SEVERAL_FEEDS)
