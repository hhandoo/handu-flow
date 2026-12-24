"""The log folder is left out of validation whatever separators its path uses."""

from __future__ import annotations

from pathlib import PurePosixPath, PureWindowsPath

import pytest

from handuflow.platform.storage.base import StoragePath
from handuflow.platform.validation import base


@pytest.mark.parametrize("ignored", ["C:/p/logs", "C:\\p/logs", "C:\\p\\logs\\"])
def test_windows_paths_match_with_either_separator(
    monkeypatch: pytest.MonkeyPatch, ignored: str
) -> None:
    monkeypatch.setattr(base, "PurePath", PureWindowsPath)
    matches = base.Validation._is_ignored_directory
    assert matches(StoragePath("C:\\p\\logs"), {ignored})
    assert not matches(StoragePath("C:\\p\\feeds\\logs"), {ignored})


def test_a_backslash_is_part_of_the_name_on_other_systems(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(base, "PurePath", PurePosixPath)
    matches = base.Validation._is_ignored_directory
    assert matches(StoragePath("/p/./logs/"), {"/p/logs"})
    assert not matches(StoragePath("/p/x\\logs"), {"/p/x/logs"})
