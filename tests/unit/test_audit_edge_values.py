"""Edge values in config.ini, feed files and the report that used to slip through."""

from __future__ import annotations

import json
import math
from datetime import datetime
from pathlib import Path

import pytest

from handuflow.platform.logging.standard import (
    _purge_expired_standard_logs,  # pyright: ignore[reportPrivateUsage]
)
from handuflow.platform.storage import StoragePath
from handuflow.platform.storage.providers.local import LocalStorageProvider
from handuflow.reporting.writer import _json_safe  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("days", [365, 999_999, 10**12])
def test_any_log_retention_works_on_every_run(tmp_path: Path, days: int) -> None:
    """From about 739,000 days on, every run after the first ended in an OverflowError."""

    now = datetime(2026, 1, 1)
    for year in ("0001", "2025"):
        (tmp_path / year / "06" / "01").mkdir(parents=True)
    _purge_expired_standard_logs(StoragePath(str(tmp_path)), LocalStorageProvider(), days, now=now)
    assert (tmp_path / "2025" / "06" / "01").exists()
    assert (tmp_path / "0001" / "06" / "01").exists() == (days != 365)


def test_the_report_is_valid_json_for_every_number() -> None:
    report = {"to_exc": math.inf, "nested": [{"from_inc": -math.inf}, (math.nan, 1.5)], "n": 1}
    text = json.dumps(_json_safe(report), allow_nan=False)
    assert json.loads(text) == {
        "to_exc": "inf",
        "nested": [{"from_inc": "-inf"}, ["nan", 1.5]],
        "n": 1,
    }
