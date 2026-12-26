"""Stage 2, rule 3: EnforceFeedMeta checks feed_meta in every feed file.

It also covers YAML problems shared by all feed rules (they use one loader).
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hf_validation_helpers import DELETE, valid_feed

from handuflow.platform.exceptions.errors.validation import ValidationErrors as VE
from handuflow.platform.validation.validations.enforce_feed_meta import EnforceFeedMeta

RULE = EnforceFeedMeta()


@pytest.fixture
def feed_dir(make_hf_dir: Callable[..., Path]) -> Callable[..., Path]:
    """Return a factory for a directory holding one feed with the given changes."""

    def _feed_dir(changes: dict[str, Any]) -> Path:
        return make_hf_dir({"orders/orders.yml": valid_feed(**changes)})

    return _feed_dir


def test_valid_feed_meta_passes(
    feed_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    unique_identifier plus vacuum_hours is a complete feed_meta.
    """
    result = validate(RULE, feed_dir({}))

    assert (result.validation_key, result.passed) == (4, True)


@pytest.mark.parametrize(
    "changes",
    [
        pytest.param({"feed_meta.vacuum_hours": 168}, id="vacuum_min"),
        pytest.param({"feed_meta.vacuum_hours": 26280}, id="vacuum_max"),
        pytest.param({"feed_meta.depends_on": None}, id="depends_on_null"),
        pytest.param({"feed_meta.depends_on": []}, id="depends_on_empty"),
        pytest.param({"feed_meta.pipeline": None}, id="pipeline_null"),
        pytest.param({"feed_meta.pipeline": "nightly_ingest"}, id="pipeline_set"),
        pytest.param({"feed_meta.lease_wait_seconds": None}, id="lease_wait_null"),
        pytest.param({"feed_meta.lease_wait_seconds": 0}, id="lease_wait_min"),
        pytest.param({"feed_meta.lease_wait_seconds": 2.5}, id="lease_wait_float"),
        pytest.param({"feed_meta.lease_wait_seconds": 86400}, id="lease_wait_max"),
    ],
)
def test_valid_optional_values_pass(
    changes: dict[str, Any],
    feed_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    Boundary vacuum_hours and every allowed form of depends_on and pipeline should pass.
    """
    assert validate(RULE, feed_dir(changes)).passed


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        pytest.param({"feed_meta": DELETE}, VE.FEED_META_MISSING, id="feed_meta_missing"),
        pytest.param({"feed_meta": None}, VE.FEED_META_MISSING, id="feed_meta_null"),
        pytest.param({"feed_meta": ["a"]}, VE.FEED_META_INVALID, id="feed_meta_list"),
        pytest.param(
            {"feed_meta.unique_identifier": DELETE},
            VE.FEED_META_UNIQUE_IDENTIFIER_MISSING,
            id="id_missing",
        ),
        pytest.param(
            {"feed_meta.unique_identifier": "  "},
            VE.FEED_META_UNIQUE_IDENTIFIER_MISSING,
            id="id_blank",
        ),
        pytest.param(
            {"feed_meta.unique_identifier": 42},
            VE.FEED_META_UNIQUE_IDENTIFIER_MISSING,
            id="id_number",
        ),
        pytest.param(
            {"feed_meta.vacuum_hours": DELETE},
            VE.FEED_META_VACUUM_HOURS_MISSING,
            id="vacuum_missing",
        ),
        pytest.param(
            {"feed_meta.vacuum_hours": "168"},
            VE.FEED_META_VACUUM_HOURS_INVALID,
            id="vacuum_string",
        ),
        pytest.param(
            {"feed_meta.vacuum_hours": 168.0},
            VE.FEED_META_VACUUM_HOURS_INVALID,
            id="vacuum_float",
        ),
        pytest.param(
            {"feed_meta.vacuum_hours": True},
            VE.FEED_META_VACUUM_HOURS_INVALID,
            id="vacuum_bool",
        ),
        pytest.param(
            {"feed_meta.vacuum_hours": 167},
            VE.FEED_META_VACUUM_HOURS_OUT_OF_RANGE,
            id="vacuum_below_min",
        ),
        pytest.param(
            {"feed_meta.vacuum_hours": 26281},
            VE.FEED_META_VACUUM_HOURS_OUT_OF_RANGE,
            id="vacuum_above_max",
        ),
        pytest.param(
            {"feed_meta.depends_on": "customers"},
            VE.FEED_META_DEPENDS_ON_INVALID,
            id="depends_on_string",
        ),
        pytest.param(
            {"feed_meta.depends_on": ["customers", ""]},
            VE.FEED_META_DEPENDS_ON_INVALID,
            id="depends_on_blank_item",
        ),
        pytest.param(
            {"feed_meta.depends_on": [7]},
            VE.FEED_META_DEPENDS_ON_INVALID,
            id="depends_on_number_item",
        ),
        pytest.param(
            {"feed_meta.pipeline": ""},
            VE.FEED_META_PIPELINE_INVALID,
            id="pipeline_blank",
        ),
        pytest.param(
            {"feed_meta.pipeline": 5},
            VE.FEED_META_PIPELINE_INVALID,
            id="pipeline_number",
        ),
        pytest.param(
            {"feed_meta.lease_wait_seconds": -1},
            VE.FEED_META_LEASE_WAIT_SECONDS_INVALID,
            id="lease_wait_negative",
        ),
        pytest.param(
            {"feed_meta.lease_wait_seconds": 86401},
            VE.FEED_META_LEASE_WAIT_SECONDS_INVALID,
            id="lease_wait_above_max",
        ),
        pytest.param(
            {"feed_meta.lease_wait_seconds": "30"},
            VE.FEED_META_LEASE_WAIT_SECONDS_INVALID,
            id="lease_wait_string",
        ),
        pytest.param(
            {"feed_meta.lease_wait_seconds": True},
            VE.FEED_META_LEASE_WAIT_SECONDS_INVALID,
            id="lease_wait_bool",
        ),
    ],
)
def test_invalid_feed_meta_is_rejected(
    changes: dict[str, Any],
    expected: Any,
    feed_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    Each invalid feed_meta value should be rejected with its own error.
    """
    rejects(RULE, feed_dir(changes), expected)


def test_depends_on_existing_feeds_passes(
    make_hf_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    depends_on may list other feeds by their unique_identifier.
    """
    hf_dir = make_hf_dir(
        {
            "orders/orders.yml": valid_feed(**{"feed_meta.depends_on": ["customers", "products"]}),
            "customers/customers.yml": valid_feed(**{"feed_meta.unique_identifier": "customers"}),
            "products/products.yml": valid_feed(**{"feed_meta.unique_identifier": "products"}),
        }
    )

    assert validate(RULE, hf_dir).passed


def test_every_feed_file_is_checked(
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    One bad feed among valid ones should fail the rule.
    """
    hf_dir = make_hf_dir(
        {
            "a/a.yml": valid_feed(**{"feed_meta.unique_identifier": "a"}),
            "b/b.yml": valid_feed(**{"feed_meta.vacuum_hours": 1}),
            "c/c.yml": valid_feed(**{"feed_meta.unique_identifier": "c"}),
        }
    )

    rejects(RULE, hf_dir, VE.FEED_META_VACUUM_HOURS_OUT_OF_RANGE)


@pytest.mark.parametrize(
    "content",
    [
        pytest.param("feed_meta: [unclosed\n", id="syntax_error"),
        pytest.param("- just\n- a list\n", id="top_level_list"),
        pytest.param("", id="empty_file"),
        pytest.param("plain text\n", id="scalar"),
    ],
)
def test_file_that_is_not_a_yaml_mapping_is_rejected(
    content: str,
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    A feed file must parse as YAML and hold a mapping at the top level.
    """
    rejects(RULE, make_hf_dir({"orders/orders.yml": content}), VE.FEED_CONFIGURATION_INVALID_YML)


def test_feed_file_that_is_not_utf8_gets_an_encoding_error(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    A feed that is not UTF-8 should not be reported as "No YAML files were found".
    """
    from handuflow.platform.exceptions.domains.validation import ValidationError

    content = "feed_meta:\n  unique_identifier: café\n  vacuum_hours: 168\n".encode("latin-1")
    context = configure(make_hf_dir({"orders/orders.yml": content}))

    with pytest.raises(ValidationError) as exc_info:
        RULE.validate(context)

    error = exc_info.value.error
    assert error is not VE.FEED_CONFIGURATION_YML_MISSING, (
        f"a feed file with bad encoding was reported as {error.code}: '{error.message}'"
    )


def test_unique_identifier_must_be_unique_across_feeds(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Two feeds with the same unique_identifier should fail validation, not only the
    load planner later (which raises a plain ValueError).
    """
    hf_dir = make_hf_dir({"a/a.yml": valid_feed(), "b/b.yml": valid_feed()})

    result_or_error = _outcome(RULE, configure(hf_dir))

    assert result_or_error != "passed", "two feeds share unique_identifier 'orders'"


def test_depends_on_must_name_an_existing_feed(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    depends_on naming a feed that does not exist should fail validation, not only
    the load planner later.
    """
    hf_dir = make_hf_dir({"a/a.yml": valid_feed(**{"feed_meta.depends_on": ["no_such_feed"]})})

    assert _outcome(RULE, configure(hf_dir)) != "passed", "depends_on: ['no_such_feed']"


def _outcome(rule: Any, context: Any) -> str:
    from handuflow.platform.exceptions.domains.validation import ValidationError

    try:
        rule.validate(context)
    except ValidationError as exc:
        return exc.code
    return "passed"
