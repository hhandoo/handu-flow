"""Support code for the QA packaging tests (tests/qa/packaging).

The dist-dependent tests read ``dist/`` at the repository root (``python -m build``) and
skip with a clear reason when it holds no wheel or sdist. Nothing here needs network:
"clean environments" are simulated by running the interpreter with ``-I -S`` and a
``sys.path`` that holds only the extracted wheel plus symlinks to the chosen third-party
packages from the current environment.
"""

from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[3]
DIST = REPO / "dist"
WORKFLOWS = REPO / ".github" / "workflows"


def one_dist(pattern: str) -> Path:
    found = sorted(DIST.glob(pattern))
    if not found:
        pytest.skip(f"no {pattern} in {DIST}; run `python -m build` first")
    assert len(found) == 1, f"expected one {pattern} in dist/, found {found}"
    return found[0]


def wheel_names() -> list[str]:
    return zipfile.ZipFile(one_dist("*.whl")).namelist()


def wheel_metadata() -> str:
    wheel = zipfile.ZipFile(one_dist("*.whl"))
    name = next(n for n in wheel.namelist() if n.endswith(".dist-info/METADATA"))
    return wheel.read(name).decode()


def sdist_names() -> list[str]:
    with tarfile.open(one_dist("*.tar.gz")) as sdist:
        return sdist.getnames()


def sdist_relative(names: list[str]) -> list[str]:
    """Names without the ``handu_flow-<version>/`` root folder."""
    return [n.split("/", 1)[1] for n in names if "/" in n and n.split("/", 1)[1]]


def _package_dir(module: str) -> Path:
    spec = importlib.util.find_spec(module)
    if spec is None or spec.origin is None:
        pytest.skip(f"{module} is not installed in the test environment")
    origin = Path(spec.origin)
    return origin.parent if origin.name == "__init__.py" else origin


def isolated_path(tmp_path: Path, modules: list[str]) -> Path:
    """A directory holding the extracted wheel and symlinks to ``modules`` only."""
    root = tmp_path / "isolated_site"
    root.mkdir()
    zipfile.ZipFile(one_dist("*.whl")).extractall(root)
    for module in modules:
        source = _package_dir(module)
        os.symlink(source, root / source.name)
    return root


def run_isolated(path: Path, code: str) -> subprocess.CompletedProcess[str]:
    """Run ``code`` with no site-packages: only the stdlib and ``path`` are importable."""
    program = f"import sys; sys.path[:0] = [{str(path)!r}]\n{code}"
    return subprocess.run(
        [sys.executable, "-I", "-S", "-c", program],
        capture_output=True,
        text=True,
        cwd=path,
        timeout=300,
    )
