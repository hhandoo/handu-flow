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
