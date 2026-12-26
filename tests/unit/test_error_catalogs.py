"""Every error code is unique, well formed and has a message."""

from __future__ import annotations

import re

import pytest

from handuflow.platform.exceptions.definition import ErrorDefinition
from handuflow.platform.exceptions.errors.configuration import ConfigurationErrors
from handuflow.platform.exceptions.errors.data_quality import DataQualityErrors
from handuflow.platform.exceptions.errors.dispatch import DispatchErrors
from handuflow.platform.exceptions.errors.load import LoadErrors
from handuflow.platform.exceptions.errors.manifest import ManifestErrors
from handuflow.platform.exceptions.errors.planning import PlanningErrors
from handuflow.platform.exceptions.errors.restore import RestoreErrors
from handuflow.platform.exceptions.errors.storage import StorageErrors
from handuflow.platform.exceptions.errors.validation import ValidationErrors

CATALOGS = (
    ConfigurationErrors,
    DataQualityErrors,
    DispatchErrors,
    LoadErrors,
    ManifestErrors,
    PlanningErrors,
    RestoreErrors,
    StorageErrors,
    ValidationErrors,
)


def _definitions() -> list[tuple[str, str, ErrorDefinition]]:
    return [
        (catalog.__name__, name, value)
        for catalog in CATALOGS
        for name, value in vars(catalog).items()
        if isinstance(value, ErrorDefinition)
    ]


def test_every_catalog_defines_errors() -> None:
    names = {catalog for catalog, _, _ in _definitions()}
    assert names == {catalog.__name__ for catalog in CATALOGS}


def test_codes_are_unique_across_catalogs() -> None:
    seen: dict[str, str] = {}
    duplicates = []
    for catalog, name, definition in _definitions():
        where = f"{catalog}.{name}"
        if definition.code in seen:
            duplicates.append((definition.code, seen[definition.code], where))
        seen[definition.code] = where
    assert duplicates == []


@pytest.mark.parametrize(("catalog", "name", "definition"), _definitions())
def test_code_format_and_message(catalog: str, name: str, definition: ErrorDefinition) -> None:
    assert re.fullmatch(r"HF-[A-Z-]+-\d{3}", definition.code), f"{catalog}.{name}"
    assert definition.message.strip(), f"{catalog}.{name} has no message"
