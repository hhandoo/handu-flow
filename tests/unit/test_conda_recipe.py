"""The conda recipe repeats a few facts of pyproject.toml. This keeps the two the same."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]
RECIPE = yaml.safe_load((REPO / "conda-recipe" / "recipe.yaml").read_text(encoding="utf-8"))
PYPROJECT = tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))
PROJECT = PYPROJECT["project"]


def _specs(requirements: list[str]) -> dict[str, set[str]]:
    """``["PyYAML>=6,<7"]`` or ``["pyyaml >=6,<7"]`` as ``{"pyyaml": {">=6", "<7"}}``."""
    found = {}
    for requirement in requirements:
        match = re.fullmatch(r"([A-Za-z0-9._-]+)\s*([<>=!~][^;\[\]]*)?", requirement)
        assert match, f"extend this test to compare {requirement!r}"
        limits = (match[2] or "").replace(" ", "")
        found[match[1].lower()] = set(filter(None, limits.split(",")))
    return found


PYTHON = f"python {PROJECT['requires-python']}"


def test_run_requirements_are_the_projects() -> None:
    assert _specs(RECIPE["requirements"]["run"]) == _specs([PYTHON, *PROJECT["dependencies"]])


def test_constraints_are_the_spark_extra() -> None:
    extra = PROJECT["optional-dependencies"]["spark"]
    assert _specs(RECIPE["requirements"]["run_constraints"]) == _specs(extra)


def test_host_requirements_are_the_build_system() -> None:
    expected = _specs([PYTHON, "pip", *PYPROJECT["build-system"]["requires"]])
    assert _specs(RECIPE["requirements"]["host"]) == expected


def test_metadata_matches() -> None:
    about = RECIPE["about"]
    assert RECIPE["package"]["name"] == PROJECT["name"]
    assert about["license"] == PROJECT["license"]
    assert [about["license_file"]] == PROJECT["license-files"]
    for conda_name, name in (
        ("homepage", "Homepage"),
        ("repository", "Repository"),
        ("documentation", "Documentation"),
    ):
        assert about[conda_name] == PROJECT["urls"][name]


def test_package_is_tested_on_every_supported_python() -> None:
    prefix = "Programming Language :: Python :: 3."
    supported = {c.rsplit(" ", 1)[1] for c in PROJECT["classifiers"] if c.startswith(prefix)}
    tested = {
        spec.removeprefix("python ").removesuffix(".*")
        for test in RECIPE["tests"]
        for spec in test.get("requirements", {}).get("run", [])
        if spec.startswith("python ")
    }
    assert tested == supported
