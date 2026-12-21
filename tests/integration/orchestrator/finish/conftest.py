"""Fixtures for the stage 8 (finish) contract tests."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from hf_finish_helpers import Run, drop_loggers, write_hf_dir


@pytest.fixture
def run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Run]:
    root = tmp_path / "hf"
    write_hf_dir(root)
    yield Run(root=root, monkeypatch=monkeypatch)
    drop_loggers()
