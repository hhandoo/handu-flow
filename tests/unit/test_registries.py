"""The load-type and check registries agree with what validation accepts."""

from __future__ import annotations

from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.data_quality.manager import CHECK_REGISTRY
from handuflow.platform.validation.validations.enforce_data_quality_checks import (
    VALID_CHECK_NAMES,
)
from handuflow.platform.validation.validations.enforce_load_details import (
    CHANGE_FEED_LOAD_TYPES,
    LOAD_TYPES,
)


def test_every_valid_load_type_has_a_strategy() -> None:
    assert (
        set(STRATEGIES)
        == set(LOAD_TYPES)
        == {
            "FULL_LOAD",
            "APPEND_LOAD",
            "INCREMENTAL_CDC",
            "SCD_TYPE_2",
        }
    )


def test_change_feed_load_types_are_the_incremental_ones() -> None:
    assert set(CHANGE_FEED_LOAD_TYPES) == {"APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"}


def test_strategies_declare_their_load_type() -> None:
    for load_type, strategy in STRATEGIES.items():
        assert strategy.LOAD_TYPE == load_type


def test_every_valid_check_name_has_an_implementation() -> None:
    assert set(CHECK_REGISTRY) == set(VALID_CHECK_NAMES)
