"""scripts/release_label.py: the versions shown on a GitHub Release."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "release_label.py"
_spec = importlib.util.spec_from_file_location("release_label", SCRIPT)
assert _spec is not None and _spec.loader is not None
release_label = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(release_label)

INSTALLED = {
    "handu-flow": "1.1.0",
    "pyspark": "4.3.0",
    "delta-spark": "4.5.0",
    "pyyaml": "6.0.5",
    "py4j": "0.10.9.9",
    "pip": "26.0",
}
PINS = "handu-flow-1.1.0-spark-4.3.0-delta-4.5.0-java-21-python-3.13.txt"


def test_title_pins_and_table_show_the_installed_versions() -> None:
    files = release_label.describe(INSTALLED, "21", "3.13")
    assert set(files) == {"title.txt", "compatibility.md", PINS}
    assert (
        files["title.txt"] == "handu-flow 1.1.0 (Spark 4.3.0, Delta 4.5.0, Java 21, Python 3.13)\n"
    )
    assert files[PINS].splitlines() == [
        "delta-spark==4.5.0",
        "py4j==0.10.9.9",
        "pyspark==4.3.0",
        "pyyaml==6.0.5",
    ]
    assert "| 4.3.0 | 4.5.0 | 21 | 3.13 | 6.0.5 |" in files["compatibility.md"]
    assert PINS in files["compatibility.md"]


def test_a_missing_library_is_an_error_not_a_blank() -> None:
    with pytest.raises(KeyError, match="pyspark"):
        release_label.describe({"handu-flow": "1.1.0"}, "21", "3.13")


@pytest.mark.parametrize(
    ("output", "major"),
    [('openjdk version "21.0.5" 2024-10-15', "21"), ('java version "1.8.0_392"', "8")],
)
def test_java_major(output: str, major: str) -> None:
    assert release_label.java_major(output) == major


def test_java_major_refuses_unknown_output() -> None:
    with pytest.raises(ValueError, match="no Java version"):
        release_label.java_major("command not found")
