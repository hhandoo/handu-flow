"""The repository's example sandbox (examples/handuflow_dir) passes the address rule.

This file needs the repository checkout: examples/ is not in the source distribution,
so MANIFEST.in leaves this file out of the sdist too (regression for QA defect C68).
"""

from __future__ import annotations

import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from handuflow.platform.exceptions.domains.validation import ValidationError
from handuflow.platform.validation.validations.enforce_source_and_target import (
    EnforceSourceAndTarget,
)

SANDBOX_DIR = Path(__file__).parents[5] / "examples" / "handuflow_dir"
ADDRESS_RULE = EnforceSourceAndTarget()


def test_sandbox_feeds_pass(
    tmp_path: Path,
    configure: Callable[..., Any],
) -> None:
    """
    The feeds in examples/handuflow_dir should pass the source/target rule.
    """
    sandbox_copy = tmp_path / "sandbox"
    shutil.copytree(SANDBOX_DIR, sandbox_copy, ignore=shutil.ignore_patterns("logs"))
    config = sandbox_copy / "config.ini"
    config.write_text(
        config.read_text(encoding="utf-8").replace(
            "system_name=HanduFLOW", "system_name=HFValSandbox"
        ),
        encoding="utf-8",
    )

    try:
        ADDRESS_RULE.validate(configure(sandbox_copy))
    except ValidationError as exc:
        pytest.fail(f"sandbox feeds fail validation: {exc.code} '{exc.message}'")
