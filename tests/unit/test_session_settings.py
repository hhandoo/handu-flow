"""The session settings a load changes are put back, whatever fails."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from typing import Any

import pytest

from handuflow.data_flow_manager.load_strategy.base import LoadStrategy

BEFORE = {"a": "true", "b": "true"}
STRICT = {"a": "false", "b": "false", "c": "false"}


class Conf:
    """A session configuration that refuses some changes."""

    def __init__(self, refused: set[tuple[str, str]]) -> None:
        self.values = dict(BEFORE)
        self.refused = refused

    def get(self, key: str, default: str | None = None) -> str | None:
        return self.values.get(key, default)

    def set(self, key: str, value: str) -> None:
        if (key, value) in self.refused:
            raise RuntimeError(f"refused {key}={value}")
        self.values[key] = value

    def unset(self, key: str) -> None:
        self.values.pop(key, None)


def _load(*refused: tuple[str, str]) -> tuple[Any, Conf]:
    conf = Conf(set(refused))
    load: Any = SimpleNamespace(
        spark_session=SimpleNamespace(conf=conf),
        configuration_context=SimpleNamespace(
            logging=SimpleNamespace(logger=logging.getLogger("hf-test-settings"))
        ),
    )
    load._restore_settings = lambda previous: LoadStrategy._restore_settings(load, previous)
    return load, conf


def test_settings_are_changed_for_the_block_only() -> None:
    load, conf = _load()
    with LoadStrategy._session_settings(load, STRICT):
        assert conf.values == STRICT
    assert conf.values == BEFORE


def test_a_refused_change_leaves_no_setting_changed() -> None:
    load, conf = _load(("b", "false"))
    with (
        pytest.raises(RuntimeError, match="refused b=false"),
        LoadStrategy._session_settings(load, STRICT),
    ):
        pytest.fail("the block ran")
    assert conf.values == BEFORE


def test_a_refused_restore_is_raised_after_the_others_are_restored() -> None:
    load, conf = _load(("a", "true"))
    with (
        pytest.raises(RuntimeError, match="refused a=true"),
        LoadStrategy._session_settings(load, STRICT),
    ):
        pass
    assert conf.values == {"a": "false", "b": "true"}


def test_the_error_of_the_load_is_kept_when_a_restore_is_refused(
    caplog: pytest.LogCaptureFixture,
) -> None:
    load, conf = _load(("a", "true"))
    with (
        caplog.at_level(logging.WARNING, logger="hf-test-settings"),
        pytest.raises(ValueError, match="the load failed"),
        LoadStrategy._session_settings(load, STRICT),
    ):
        raise ValueError("the load failed")
    assert conf.values == {"a": "false", "b": "true"}
    assert "refused a=true" in caplog.text
