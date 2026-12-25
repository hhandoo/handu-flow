"""Build the Windows app folder and a zip of it. Run on Windows, in a virtual environment
with ``requirements-build.txt`` and handu-flow installed:

    python packaging/build.py --work <temporary folder> --out <result folder>
"""

from __future__ import annotations

import argparse
import importlib.util
import os
import re
import shutil
import sys
from importlib.metadata import distribution
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NAME = "handu-flow-configurator"
BUNDLED = (
    "handu-flow", "PyYAML", "pywebview", "pythonnet", "clr_loader", "cffi", "pycparser",
    "bottle", "proxy_tools", "typing_extensions", "pyinstaller",
)  # fmt: skip
# Never needed: Spark (the app must work without it), and parts of Python for other uses.
EXCLUDED = (
    "pyspark", "delta", "py4j", "tkinter", "unittest", "pydoc", "doctest", "pdb", "sqlite3",
    "setuptools", "pip", "numpy", "pandas", "PIL", "cefpython3", "qtpy", "gi",
)  # fmt: skip


def library_modules() -> list[str]:
    """handu-flow's configuration and validation modules, found without importing it."""

    spec = importlib.util.find_spec("handuflow")
    if spec is None or not spec.submodule_search_locations:
        raise SystemExit("handu-flow is not installed in this environment.")
    base = Path(next(iter(spec.submodule_search_locations)))
    files = [base / "_version.py"]
    files += [*(base / "platform").rglob("*.py"), *(base / "dataclasses").rglob("*.py")]
    names = (path.relative_to(base).with_suffix("").parts for path in files if path.exists())
    return sorted({".".join(("handuflow", *parts)).removesuffix(".__init__") for parts in names})


def version_file(work: Path, version: str) -> Path:
    numbers = ", ".join([*version.split("."), "0"])
    strings = "".join(
        f"StringStruct({key!r}, {value!r}), "
        for key, value in {
            "FileDescription": "handu-flow configurator",
            "ProductName": "handu-flow configurator",
            "FileVersion": version,
            "ProductVersion": version,
            "LegalCopyright": "MIT licence; see the licenses folder",
        }.items()
    )
    path = work / "version.txt"
    path.write_text(
        f"VSVersionInfo(ffi=FixedFileInfo(filevers=({numbers}), prodvers=({numbers})), "
        f"kids=[StringFileInfo([StringTable('040904B0', [{strings}])]), "
        "VarFileInfo([VarStruct('Translation', [1033, 1200])])])",
        encoding="utf-8",
    )
    return path


def copy_licences(target: Path) -> None:
    target.mkdir()
    shutil.copy(ROOT / "THIRD_PARTY_NOTICES.txt", target)
    shutil.copy(Path(sys.base_prefix) / "LICENSE.txt", target / "Python-LICENSE.txt")
    for name in BUNDLED:
        found = [
            file
            for file in distribution(name).files or []
            if ".dist-info" in str(file) and re.search(r"licen[cs]e|copying", file.name, re.I)
        ]
        if not found and name != "proxy_tools":  # its text is in the notices file
            raise SystemExit(f"No licence file in {name}")
        for file in found:
            shutil.copy(str(file.locate()), target / f"{name}-{file.name}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    options = parser.parse_args()
    if sys.platform != "win32":
        raise SystemExit("PyInstaller builds for the system it runs on: run this on Windows.")
    work, out = options.work.resolve(), options.out.resolve()
    work.mkdir(parents=True, exist_ok=True)
    out.mkdir(parents=True, exist_ok=True)
    # Otherwise PyInstaller keeps a cache in the user's profile.
    os.environ["PYINSTALLER_CONFIG_DIR"] = str(work / "cache")

    source = (ROOT / "handuflow_configurator" / "__init__.py").read_text(encoding="utf-8")
    match = re.search(r'__version__ = "([\d.]+)"', source)
    assert match is not None
    start = work / "start.py"
    start.write_text(
        "import sys\nfrom handuflow_configurator.__main__ import main\nsys.exit(main())\n",
        encoding="utf-8",
    )

    from PyInstaller.__main__ import run

    ui = ROOT / "handuflow_configurator" / "ui"
    run(
        [
            str(start), "--name", NAME, "--onedir", "--windowed", "--noconfirm", "--clean",
            "--log-level", "WARN", "--noupx",
            "--icon", str(ROOT / "packaging" / "app.ico"),
            "--paths", str(ROOT),
            "--add-data", f"{ui}{os.pathsep}handuflow_configurator/ui",
            "--version-file", str(version_file(work, match[1])),
            "--distpath", str(work / "dist"), "--workpath", str(work / "build"),
            "--specpath", str(work),
            *(part for name in library_modules() for part in ("--hidden-import", name)),
            *(part for name in EXCLUDED for part in ("--exclude-module", name)),
        ]
    )  # fmt: skip

    folder = work / "dist" / NAME
    copy_licences(folder / "licenses")
    archive = out / f"{NAME}-{match[1]}-win64"
    print(shutil.make_archive(str(archive), "zip", folder.parent, NAME))


if __name__ == "__main__":
    main()
