"""Stage 1: the optional [LOAD_LEASE] section of config.ini."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from handuflow.platform.configurator.dataclasses import LoadLeaseConfiguration
from handuflow.platform.exceptions import ConfigurationError, ConfigurationErrors


def test_without_the_section_the_context_has_the_defaults(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    _, context = configure(make_hf_dir())
    assert context.load_lease == LoadLeaseConfiguration()


def test_the_section_is_read_into_the_context(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    _, context = configure(
        make_hf_dir(
            overrides={
                "LOAD_LEASE": {"enabled": "false", "duration_seconds": "120", "wait_seconds": "30"}
            }
        )
    )
    assert context.load_lease.enabled is False
    assert context.load_lease.duration_seconds == 120
    assert context.load_lease.wait_seconds == 30
    assert context.load_lease.commit_margin_seconds == 40  # duration / 3


@pytest.mark.parametrize(
    "values",
    [{"duration_seconds": "10"}, {"enabled": "perhaps"}, {"unknown_key": "1"}],
)
def test_an_invalid_section_stops_configure(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    values: dict[str, str],
) -> None:
    with pytest.raises(ConfigurationError) as caught:
        configure(make_hf_dir(overrides={"LOAD_LEASE": values}))
    assert caught.value.code == ConfigurationErrors.INVALID_LOAD_LEASE.code
