"""Checks of the built distributions in ``dist/`` (run ``python -m build`` first).

Skipped when ``dist/`` holds no wheel. CI runs them after building.
"""

from __future__ import annotations

import subprocess
import sys
import tarfile
import venv
import zipfile
from pathlib import Path

import pytest

pytestmark = pytest.mark.packaging

DIST = Path(__file__).resolve().parents[2] / "dist"
FORBIDDEN_PARTS = (".ini", ".log", ".env", ".ipynb", "derby", "metastore_db", "__pycache__")


def _one(pattern: str) -> Path:
    found = sorted(DIST.glob(pattern))
    if not found:
        pytest.skip(f"no {pattern} in {DIST}; run `python -m build` first")
    assert len(found) == 1, f"expected one {pattern} in dist/, found {found}"
    return found[0]


def test_wheel_holds_only_the_package_and_licence() -> None:
    names = zipfile.ZipFile(_one("*.whl")).namelist()
    package = [n for n in names if not n.split("/")[0].endswith(".dist-info")]
    assert package and all(n.startswith("handuflow/") for n in package), package
    assert "handuflow/py.typed" in names
    assert any(n.endswith(".dist-info/licenses/LICENSE") for n in names)
    assert not [n for n in names if any(part in n for part in FORBIDDEN_PARTS)]


def test_wheel_metadata_names_handu_flow() -> None:
    wheel = zipfile.ZipFile(_one("*.whl"))
    metadata_name = next(n for n in wheel.namelist() if n.endswith(".dist-info/METADATA"))
    metadata = wheel.read(metadata_name).decode()
    assert "\nName: handu-flow\n" in metadata
    assert "\nLicense-Expression: MIT\n" in metadata
    assert "\nRequires-Python: >=3.12\n" in metadata
    assert "Provides-Extra: spark" in metadata


def test_sdist_excludes_local_artefacts() -> None:
    with tarfile.open(_one("*.tar.gz")) as sdist:
        names = sdist.getnames()
    assert any(n.endswith("/src/handuflow/__init__.py") for n in names)
    assert not [n for n in names if "/examples/" in n or "/.github/" in n or "/tests/scale/" in n]
    assert not [n for n in names if n.endswith((".log", ".ipynb")) or "derby" in n]


def test_wheel_installs_into_a_clean_environment(tmp_path: Path) -> None:
    """Without PySpark the import fails with the install hint, not a bare error."""
    wheel = _one("*.whl")
    env_dir = tmp_path / "venv"
    venv.EnvBuilder(with_pip=True).create(env_dir)
    python = env_dir / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
    subprocess.run(
        [str(python), "-m", "pip", "install", "--quiet", "--no-deps", str(wheel)], check=True
    )
    shown = subprocess.run(
        [str(python), "-m", "pip", "show", "handu-flow"], capture_output=True, text=True
    )
    assert "Name: handu-flow" in shown.stdout
    imported = subprocess.run(
        [str(python), "-c", "import handuflow"], capture_output=True, text=True
    )
    assert imported.returncode != 0
    assert 'pip install "handu-flow[spark]"' in imported.stderr
