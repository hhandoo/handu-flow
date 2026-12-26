"""The versions handu-flow supports, as the load report shows them.

``accepted`` repeats the requirements of pyproject.toml and ``tested`` the versions of the
README's compatibility table; tests/unit/test_reporting.py keeps all three equal.
"""

from __future__ import annotations

import re
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Component:
    key: str
    name: str
    purpose: str
    minimum: str
    below: str | None
    accepted: str
    tested: str

    def status(self, installed: str | None) -> str:
        """``tested``, ``accepted``, ``outside`` or ``unknown`` for an installed version."""

        found = _numbers(installed)
        if not found:
            return "unknown"
        if found < _numbers(self.minimum):
            return "outside"
        if self.below is not None and found >= _numbers(self.below):
            return "outside"
        if self.key == "java" and found[0] not in (17, 21):
            return "outside"
        tested = _numbers(self.tested)
        return "tested" if found[: len(tested)] == tested else "accepted"


COMPONENTS = (
    Component("python", "Python", "Runs handu-flow", "3.12", None, "3.12 or newer", "3.13"),
    Component(
        "spark", "Apache Spark (PySpark)", "Runs the loads", "4.1", "5",
        "4.1 or newer, below 5", "4.3.0",
    ),
    Component(
        "delta", "Delta Lake (delta-spark)", "Table format of targets", "4.5", "5",
        "4.5 or newer, below 5", "4.5.0",
    ),
    Component("java", "Java", "Needed by Spark", "17", None, "17 or 21", "21"),
    Component("pyyaml", "PyYAML", "Reads the feed files", "6", "7", "6.x", "6.0.5"),
)  # fmt: skip

NOT_VERIFIED = (
    "Databricks Runtime",
    "Unity Catalog",
    "Spark Connect",
    "cloud object stores (S3, ADLS, GCS)",
)


def _numbers(version: str | None) -> tuple[int, ...]:
    match = re.match(r"\d+(?:\.\d+)*", version or "")
    return tuple(int(part) for part in match.group().split(".")) if match else ()
