"""[LOAD_LEASE] parsing and validation (HF-CONFIGURATION-006)."""

from __future__ import annotations

import configparser

import pytest

from handuflow import ConfigurationError, ConfigurationErrors
from handuflow.platform.configurator.dataclasses.load_lease import (
    LoadLeaseConfiguration,
    parse_load_lease_section,
)


def _section(text: str) -> tuple[configparser.SectionProxy, list[str]]:
    parser = configparser.ConfigParser(interpolation=None)
    parser.read_string("[DEFAULT]\nsystem_name = demo\nenvironment = dev\n[LOAD_LEASE]\n" + text)
    return parser["LOAD_LEASE"], list(parser.defaults().keys())


def _parse(text: str) -> LoadLeaseConfiguration:
    section, defaults = _section(text)
    return parse_load_lease_section(section, ignored_keys=defaults)


def test_no_section_gives_the_documented_defaults() -> None:
    settings = parse_load_lease_section(None)
    assert settings == LoadLeaseConfiguration()
    assert settings.enabled is True
    assert settings.duration_seconds == 900
    assert settings.wait_seconds == 0
    assert settings.poll_seconds == 15
    assert settings.skew_allowance_seconds == 300
    assert settings.history_window == 50
    assert settings.commit_margin_seconds == 300
    assert settings.acquire_margin_seconds == 60
    assert settings.heartbeat_interval_seconds == 300


def test_empty_section_ignores_inherited_default_keys() -> None:
    assert _parse("") == LoadLeaseConfiguration()


def test_every_key_is_read() -> None:
    settings = _parse(
        "enabled = false\nduration_seconds = 120\nwait_seconds = 30\npoll_seconds = 5\n"
        "skew_allowance_seconds = 0\nhistory_window = 10\ncommit_margin_seconds = 60\n"
        "acquire_margin_seconds = 10\n"
    )
    assert settings == LoadLeaseConfiguration(
        enabled=False,
        duration_seconds=120,
        wait_seconds=30,
        poll_seconds=5,
        skew_allowance_seconds=0,
        history_window=10,
        commit_margin_seconds=60,
        acquire_margin_seconds=10,
    )


def test_margins_default_from_the_duration() -> None:
    settings = _parse("duration_seconds = 60\n")
    assert settings.commit_margin_seconds == 20
    assert settings.acquire_margin_seconds == 20


@pytest.mark.parametrize("value", ["yes", "On", "1", "TRUE"])
def test_boolean_spellings(value: str) -> None:
    assert _parse(f"enabled = {value}\n").enabled is True


@pytest.mark.parametrize(
    ("text", "key"),
    [
        ("enabled = maybe\n", "enabled"),
        ("duration_seconds = 59\n", "duration_seconds"),
        ("duration_seconds = 86401\n", "duration_seconds"),
        ("duration_seconds = 90.5\n", "duration_seconds"),
        ("duration_seconds = -100\n", "duration_seconds"),
        ("duration_seconds = abc\n", "duration_seconds"),
        ("duration_seconds = \n", "duration_seconds"),
        ("wait_seconds = 86401\n", "wait_seconds"),
        ("wait_seconds = -1\n", "wait_seconds"),
        ("poll_seconds = 0\n", "poll_seconds"),
        ("poll_seconds = 900\n", "poll_seconds"),
        ("skew_allowance_seconds = -5\n", "skew_allowance_seconds"),
        ("history_window = 0\n", "history_window"),
        ("history_window = 10001\n", "history_window"),
        ("commit_margin_seconds = 0\n", "commit_margin_seconds"),
        ("commit_margin_seconds = 601\n", "commit_margin_seconds"),
        ("acquire_margin_seconds = 900\n", "acquire_margin_seconds"),
        ("wait_second = 10\n", "wait_second"),
        ("duration_seconds = \u0661\u0662\u0660\n", "duration_seconds"),
    ],
)
def test_invalid_values_are_rejected(text: str, key: str) -> None:
    with pytest.raises(ConfigurationError) as caught:
        _parse(text)
    assert caught.value.code == ConfigurationErrors.INVALID_LOAD_LEASE.code
    assert caught.value.context["key"] == key
    assert caught.value.context["section"] == "LOAD_LEASE"


def test_a_short_duration_with_the_default_commit_margin_is_rejected() -> None:
    # commit margin 300 does not fit a 300 s lease (heartbeat every 100 s).
    with pytest.raises(ConfigurationError) as caught:
        _parse("duration_seconds = 300\ncommit_margin_seconds = 300\n")
    assert caught.value.context["key"] == "commit_margin_seconds"
