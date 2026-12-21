"""SystemConfigurator rejects a missing directory before touching Spark."""

from __future__ import annotations

from typing import Any, cast

import pytest

from handuflow import ConfigurationError, ConfigurationErrors, SystemConfigurator


@pytest.mark.parametrize("directory", ["", None])
def test_missing_directory_is_a_configuration_error(directory: str | None) -> None:
    with pytest.raises(ConfigurationError) as caught:
        SystemConfigurator(cast(Any, directory), cast(Any, None))
    assert caught.value.code == ConfigurationErrors.MISSING_HANDUFLOW_DIRECTORY.code
