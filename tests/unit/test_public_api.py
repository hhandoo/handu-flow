"""The documented public API imports and resolves without a Spark session."""

from __future__ import annotations

import re

import handuflow


def test_every_exported_name_resolves() -> None:
    missing = [name for name in handuflow.__all__ if not hasattr(handuflow, name)]
    assert missing == []


def test_exported_names_are_unique() -> None:
    assert len(handuflow.__all__) == len(set(handuflow.__all__))


def test_version_is_a_pep440_string() -> None:
    assert isinstance(handuflow.__version__, str)
    assert re.match(r"^\d+\.\d+\.\d+", handuflow.__version__)


def test_error_classes_share_the_base_error() -> None:
    for name in (
        "ConfigurationError",
        "DataFlowError",
        "DataQualityError",
        "StorageError",
    ):
        assert issubclass(getattr(handuflow, name), handuflow.HanduflowError)


def test_run_stages_are_the_documented_ones() -> None:
    assert [stage.value for stage in handuflow.RunStage] == [
        "VALIDATION",
        "LOAD_LEASE",
        "RESTORE_HOLD",
        "PRE_LOAD_CHECKS",
        "POST_LOAD_CHECKS",
        "COMPLETED",
    ]
