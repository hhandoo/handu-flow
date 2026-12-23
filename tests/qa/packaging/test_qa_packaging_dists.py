"""QA packaging: contents, metadata and import behaviour of the built distributions.

Reads ``dist/`` (``python -m build``); every test skips with a clear reason when the wheel
or sdist is missing. No network is used: "environments without PySpark / Delta" are
simulated with ``python -I -S`` and a sys.path holding the extracted wheel plus symlinks
to selected packages (see hf_qa_packaging_support.py).
"""

from __future__ import annotations

import importlib.metadata
import re
import shutil
import subprocess
from pathlib import Path

import pytest
from hf_qa_packaging_support import (
    REPO,
    isolated_path,
    one_dist,
    run_isolated,
    sdist_names,
    sdist_relative,
    wheel_metadata,
    wheel_names,
)
from packaging.requirements import Requirement
from packaging.version import Version

pytestmark = pytest.mark.packaging

INSTALL_HINT = 'pip install "handu-flow[spark]"'
LEAK_PARTS = (
    "tests/",
    "artifacts/",
    "uat_test/",
    "logs/",
    ".claude/",
    "reports/",
    "build/",
    "examples/",
    ".github/",
    "metastore_db",
    "spark-warehouse",
    "__pycache__",
    "derby",
)


# ------------------------------------------------------------------------------ wheel


def test_wheel_has_no_repository_leakage() -> None:
    """The wheel holds only the ``handuflow`` package and its dist-info (pyproject
    ``packages.find where=["src"]``; MANIFEST.in: "repository tooling and local artefacts
    ... stay out"). No tests, artifacts, uat_test, logs, .claude, reports or build paths."""
    names = wheel_names()
    tops = {n.split("/")[0] for n in names}
    assert tops == {"handuflow", next(t for t in tops if t.endswith(".dist-info"))}, tops
    leaked = [n for n in names if any(part in n for part in LEAK_PARTS)]
    assert leaked == []
    assert not [n for n in names if n.endswith((".ini", ".log", ".ipynb", ".env", ".xlsx"))]


def test_wheel_contains_every_tracked_source_module() -> None:
    """Invariant, not stated in docs: every git-tracked ``src/handuflow/**/*.py`` (plus the
    generated ``_version.py`` and ``py.typed``) is in the wheel, including the directories
    without ``__init__.py`` (implicit namespace packages)."""
    if shutil.which("git") is None or not (REPO / ".git").exists():
        pytest.skip("git checkout not available to list the tracked source files")
    tracked = subprocess.run(
        ["git", "-C", str(REPO), "ls-files", "src/handuflow"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    expected = {p.removeprefix("src/") for p in tracked if p.endswith((".py", "py.typed"))}
    expected |= {"handuflow/_version.py"}
    names = set(wheel_names())
    assert sorted(expected - names) == []
    extra_py = sorted(n for n in names if n.endswith(".py") and n not in expected)
    assert extra_py == []


def test_wheel_metadata_requirements_and_extras() -> None:
    """pyproject.toml / docs/INSTALLATION.md "Extras": Requires-Python >=3.13, PyYAML is the
    only hard dependency, the ``spark`` extra installs pyspark and delta-spark, and the
    test/dev/docs extras exist."""
    metadata = wheel_metadata()
    assert "\nRequires-Python: >=3.13\n" in metadata
    requires = [
        Requirement(line.split(": ", 1)[1])
        for line in metadata.splitlines()
        if line.startswith("Requires-Dist: ")
    ]
    hard = sorted(r.name.lower() for r in requires if r.marker is None)
    assert hard == ["pyyaml"]
    spark = sorted(
        r.name.lower() for r in requires if r.marker and r.marker.evaluate({"extra": "spark"})
    )
    assert spark == ["delta-spark", "pyspark"]
    extras = {
        line.split(": ", 1)[1]
        for line in metadata.splitlines()
        if line.startswith("Provides-Extra")
    }
    assert extras == {"spark", "test", "dev", "docs"}


def test_wheel_version_matches_dist_info() -> None:
    """docs/API_REFERENCE.md "Version": ``handuflow.__version__`` is the installed version;
    the wheel's generated ``_version.py`` must agree with its METADATA Version."""
    import zipfile

    wheel = zipfile.ZipFile(one_dist("*.whl"))
    version = re.search(r"^Version: (.+)$", wheel_metadata(), re.M).group(1)  # type: ignore[union-attr]
    text = wheel.read("handuflow/_version.py").decode()
    assert re.search(rf"__version__\s*=\s*(version\s*=\s*)?['\"]{re.escape(version)}['\"]", text)
    assert one_dist("*.whl").name.startswith(f"handu_flow-{version}-")


def test_wheel_spark_ranges_match_the_documented_supported_platforms() -> None:
    """Pins documented behaviour; QA review C67: not a defect, see verifier reasoning
    (test bug: the old oracle required delta-spark 4.5.0 alone to cover every PySpark the
    wheel allows, although the wheel also allows later delta-spark 4.x releases).

    README.md "Supported platforms": "PySpark 4.1 - 4.x", "delta-spark 4.5 - 4.x" and
    "Tested in CI with ... PySpark 4.3.0, delta-spark 4.5.0". Oracle: those README lines.
    The wheel's Requires-Dist ranges must be exactly the documented ranges, and the CI
    pair must satisfy both the wheel and the installed delta-spark's own pyspark pin."""
    readme = (REPO / "README.md").read_text(encoding="utf-8")
    spark = re.search(r"^\| Spark \| PySpark (\d+)\.(\d+) – (\d+)\.x \|", readme, re.M)
    delta = re.search(r"^\| Delta Lake \| delta-spark (\d+)\.(\d+) – (\d+)\.x ", readme, re.M)
    tested = re.search(r"PySpark (\d+\.\d+\.\d+), delta-spark (\d+\.\d+\.\d+)", readme)
    assert spark and delta and tested, "README Supported platforms table changed"

    requires = {
        r.name: r.specifier
        for r in (
            Requirement(line.split(": ", 1)[1])
            for line in wheel_metadata().splitlines()
            if line.startswith("Requires-Dist: ")
        )
    }
    for name, match in (("pyspark", spark), ("delta-spark", delta)):
        low, major = f"{match.group(1)}.{match.group(2)}", int(match.group(3))
        assert {str(s) for s in requires[name]} == {f">={low}", f"<{major + 1}"}, (
            name,
            str(requires[name]),
        )
    ci_pyspark, ci_delta = Version(tested.group(1)), Version(tested.group(2))
    assert ci_pyspark in requires["pyspark"]
    assert ci_delta in requires["delta-spark"]
    try:
        installed = Version(importlib.metadata.version("delta-spark"))
        delta_requires = importlib.metadata.requires("delta-spark") or []
    except importlib.metadata.PackageNotFoundError:
        pytest.skip("delta-spark is not installed in the test environment")
    if installed != ci_delta:
        pytest.skip(f"installed delta-spark {installed} is not the CI version {ci_delta}")
    delta_pyspark = next(Requirement(r) for r in delta_requires if r.startswith("pyspark"))
    assert ci_pyspark in delta_pyspark.specifier, str(delta_pyspark)


# ------------------------------------------------------------------------------ sdist


SDIST_TOP_LEVEL = {
    ".gitignore",
    "CHANGELOG.md",
    "CODE_OF_CONDUCT.md",
    "CONTRIBUTING.md",
    "LICENSE",
    "MANIFEST.in",
    "PKG-INFO",
    "README.md",
    "SECURITY.md",
    "docs",
    "mkdocs.yml",
    "pyproject.toml",
    "requirements.txt",
    "scripts",
    "setup.cfg",
    "src",
    "tests",
}


def test_sdist_top_level_is_an_allow_list() -> None:
    """MANIFEST.in: "The source distribution ships the library, its tests and docs;
    repository tooling and local artefacts (including QA evidence under artifacts/) stay
    out." Guard for C69 (the existing packaging tests only deny-list a few patterns; a
    scratch-clone experiment shipped uat_test/, .claude/ and reports/ unnoticed - see
    artifacts/enterprise-qa/evidence/packaging/c69_*). Here: an allow-list of top-level
    entries, plus no evidence/run files anywhere."""
    names = sdist_relative(sdist_names())
    tops = {n.split("/")[0] for n in names}
    assert tops - SDIST_TOP_LEVEL == set()
    assert {"src", "tests", "docs", "pyproject.toml", "LICENSE", "README.md"} <= tops
    bad = [
        n
        for n in names
        if n.endswith((".log", ".ipynb", ".xlsx", ".env", ".pyc"))
        or any(p in n for p in ("derby", "metastore_db", "spark-warehouse", "__pycache__"))
        or n.startswith(("tests/reports/", "tests/scale/", "src/handuflow/logs"))
    ]
    assert bad == []


def test_sdist_tests_do_not_need_pruned_directories() -> None:
    """Regression for QA defect C68 (fixed). MANIFEST.in: "The source distribution ships the library, its tests and
    docs" while it prunes examples/. A shipped test must therefore not need a directory the
    sdist does not contain. tests/integration/platform/validation/rules/
    test_validation_load_and_addresses.py::test_sandbox_feeds_pass copies
    ``examples/handuflow_dir`` and fails with FileNotFoundError when run from the extracted
    sdist (evidence: artifacts/enterprise-qa/evidence/packaging/sdist_suite_run.log)."""
    import tarfile

    sdist = one_dist("*.tar.gz")
    with tarfile.open(sdist) as archive:
        members = archive.getmembers()
        rel = {m.name.split("/", 1)[1] for m in members if "/" in m.name}
        tops = {n.split("/")[0] for n in rel}
        offenders = []
        for member in members:
            name = member.name.split("/", 1)[-1]
            if not (name.startswith("tests/") and name.endswith(".py")):
                continue
            text = archive.extractfile(member).read().decode("utf-8")  # type: ignore[union-attr]
            for pruned in ("examples", ".github"):
                if pruned in tops:
                    continue
                if re.search(
                    rf"[\"']{re.escape(pruned)}[\"']\s*/|/\s*[\"']{re.escape(pruned)}[\"']", text
                ):
                    offenders.append(f"{name} -> {pruned}/")
    assert offenders == []


# ------------------------------------------------------------------------------ import


def test_import_without_pyspark_names_the_spark_extra(tmp_path: Path) -> None:
    """docs/INSTALLATION.md: "Importing `handuflow` without PySpark fails with a message
    naming the `spark` extra." (wheel + PyYAML only)."""
    path = isolated_path(tmp_path, ["yaml"])
    result = run_isolated(path, "import handuflow")
    assert result.returncode != 0
    assert "ModuleNotFoundError" in result.stderr
    assert INSTALL_HINT in result.stderr


def test_import_without_delta_names_the_spark_extra(tmp_path: Path) -> None:
    """Regression for QA defect C70 (fixed). src/handuflow/__init__.py's guard says "handu-flow needs PySpark and
    Delta Lake ... install them with: pip install "handu-flow[spark]"", and
    docs/INSTALLATION.md tells managed-runtime users to ``pip install handu-flow`` without
    the extra. With PySpark present but delta-spark absent (a plain Spark runtime), the
    import must give the same install hint (invariant, not stated in docs for the
    delta-only case). Actual: a bare ``No module named 'delta'`` from load_strategy/base.py."""
    path = isolated_path(tmp_path, ["yaml", "pyspark", "py4j"])
    probe = run_isolated(path, "import pyspark, py4j; print('ok')")
    assert probe.returncode == 0, probe.stderr
    result = run_isolated(path, "import handuflow")
    assert result.returncode != 0
    assert INSTALL_HINT in result.stderr, result.stderr[-600:]


def _api_reference_public_names() -> set[str]:
    text = (REPO / "docs" / "API_REFERENCE.md").read_text(encoding="utf-8")
    public = text.split("## Public API", 1)[1].split("\n## ", 1)[0]
    names: set[str] = set()
    for heading in re.findall(r"^### (.+)$", public, re.M):
        names |= set(re.findall(r"\b([A-Z][A-Za-z]+)\b", heading))
    names |= set(re.findall(r"^class ([A-Z][A-Za-z]+)", public, re.M))
    errors = public.split("### Errors", 1)[1].split("\n### ", 1)[0]
    names |= set(re.findall(r"^\| `([A-Za-z]+)` \|", errors, re.M))
    names |= set(re.findall(r"\(`([A-Z][A-Za-z]+Errors)`", errors))
    names |= set(re.findall(r"`([A-Z][A-Za-z]+Errors)`", errors))
    return {n for n in names if n not in {"Storage", "Errors", "Version"}} | {"__version__"}


def _installed_all(tmp_path: Path) -> list[str]:
    path = isolated_path(tmp_path, ["yaml", "pyspark", "py4j", "delta"])
    result = run_isolated(path, "import handuflow; print('\\n'.join(handuflow.__all__))")
    assert result.returncode == 0, result.stderr[-800:]
    return result.stdout.split()


def test_documented_public_api_is_exported(tmp_path: Path) -> None:
    """Regression for QA defect C71 (fixed). docs/API_REFERENCE.md: "Everything listed under **Public API** is
    exported from the top level (`from handuflow import ...`)". The Errors table lists
    ``ValidationError`` (and the catalogs it names); every documented name must be in the
    built wheel's ``handuflow.__all__``."""
    documented = _api_reference_public_names()
    assert {"Orchestrator", "RunResult", "ValidationRunner", "HanduflowError"} <= documented
    exported = set(_installed_all(tmp_path))
    assert sorted(documented - exported) == []


def test_validation_error_importable_from_top_level(tmp_path: Path) -> None:
    """Regression for QA defect C71 (fixed). docs/API_REFERENCE.md "ValidationRunner": "With `raise_on_failure=True`
    the first failure is raised as `ValidationError`", listed under Public API, which is
    "exported from the top level". ``from handuflow import ValidationError`` must work and
    be the class ValidationRunner raises."""
    path = isolated_path(tmp_path, ["yaml", "pyspark", "py4j", "delta"])
    result = run_isolated(
        path,
        "from handuflow import ValidationError, HanduflowError\n"
        "from handuflow.platform.exceptions.domains.validation import ValidationError as V\n"
        "assert ValidationError is V and issubclass(V, HanduflowError)\n"
        "print('ok')",
    )
    assert result.returncode == 0, result.stderr[-600:]
    assert result.stdout.strip() == "ok"


def test_all_exported_names_resolve_in_built_wheel(tmp_path: Path) -> None:
    """docs/API_REFERENCE.md: names under Public API are exported from the top level;
    every name in the built wheel's ``__all__`` resolves, is unique, and ``__version__``
    equals the distribution metadata version."""
    path = isolated_path(tmp_path, ["yaml", "pyspark", "py4j", "delta"])
    result = run_isolated(
        path,
        "import handuflow, re\n"
        "names = handuflow.__all__\n"
        "assert len(names) == len(set(names)), names\n"
        "missing = [n for n in names if not hasattr(handuflow, n)]\n"
        "assert not missing, missing\n"
        "print(handuflow.__version__)",
    )
    assert result.returncode == 0, result.stderr[-600:]
    version = re.search(r"^Version: (.+)$", wheel_metadata(), re.M).group(1)  # type: ignore[union-attr]
    assert result.stdout.strip() == version
