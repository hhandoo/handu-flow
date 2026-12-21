"""Validation rules for the change-feed load types and shared targets (docs/load-types.md).

APPEND_LOAD, INCREMENTAL_CDC and SCD_TYPE_2 need Delta sources and targets and
no custom selection; every load type needs a target no other feed writes.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hf_validation_helpers import valid_feed

from handuflow.platform.exceptions.errors.validation import ValidationErrors as VE
from handuflow.platform.validation.validations.enforce_load_details import EnforceLoadDetails
from handuflow.platform.validation.validations.enforce_source_and_target import (
    EnforceSourceAndTarget,
)

LOAD_RULE = EnforceLoadDetails()
ADDRESS_RULE = EnforceSourceAndTarget()
CHANGE_FEED_TYPES = ["APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]


@pytest.fixture
def feed_dir(make_hf_dir: Callable[..., Path]) -> Callable[..., Path]:
    def _feed_dir(changes: dict[str, Any]) -> Path:
        return make_hf_dir({"orders/orders.yml": valid_feed(**changes)})

    return _feed_dir


@pytest.mark.parametrize("load_type", CHANGE_FEED_TYPES)
def test_change_feed_load_types_pass(
    load_type: str,
    feed_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    A Delta-to-Delta feed without custom selection is valid for every load type.
    """
    result = validate(LOAD_RULE, feed_dir({"load_details.type": load_type}))

    assert result.passed


@pytest.mark.parametrize("load_type", CHANGE_FEED_TYPES)
@pytest.mark.parametrize("section", ["source", "target"])
def test_change_feed_load_types_need_delta(
    load_type: str,
    section: str,
    feed_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    A non-Delta source or target is rejected.
    """
    hf_dir = feed_dir({"load_details.type": load_type, f"{section}.format": "parquet"})

    rejects(LOAD_RULE, hf_dir, VE.LOAD_TYPE_REQUIRES_DELTA)


@pytest.mark.parametrize("load_type", CHANGE_FEED_TYPES)
def test_change_feed_load_types_refuse_custom_selection(
    load_type: str,
    feed_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    custom_selection.enabled: true is rejected.
    """
    hf_dir = feed_dir(
        {
            "load_details.type": load_type,
            "feed_specs.custom_selection": {"enabled": True, "sql_file": "q.sql"},
        }
    )

    rejects(LOAD_RULE, hf_dir, VE.LOAD_TYPE_CUSTOM_SELECTION_UNSUPPORTED)


def test_full_load_keeps_custom_selection_and_other_formats(
    feed_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    FULL_LOAD is not restricted by the change-feed rules.
    """
    hf_dir = feed_dir(
        {
            "source.format": "parquet",
            "feed_specs.custom_selection": {"enabled": True, "sql_file": "q.sql"},
        }
    )

    assert validate(LOAD_RULE, hf_dir).passed


def test_two_feeds_writing_one_target_are_rejected(
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    Each target table is written by only one feed (names compared ignoring case).
    """
    hf_dir = make_hf_dir(
        {
            "a/a.yml": valid_feed(**{"feed_meta.unique_identifier": "a"}),
            "b/b.yml": valid_feed(
                **{"feed_meta.unique_identifier": "b", "target.name": "ORDERS"}
            ),
        }
    )

    rejects(ADDRESS_RULE, hf_dir, VE.TARGET_WRITTEN_BY_SEVERAL_FEEDS)


def test_feeds_writing_different_targets_pass(
    make_hf_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    Two feeds reading one source into different targets are valid.
    """
    hf_dir = make_hf_dir(
        {
            "a/a.yml": valid_feed(**{"feed_meta.unique_identifier": "a"}),
            "b/b.yml": valid_feed(
                **{"feed_meta.unique_identifier": "b", "target.name": "orders_copy"}
            ),
        }
    )

    assert validate(ADDRESS_RULE, hf_dir).passed
