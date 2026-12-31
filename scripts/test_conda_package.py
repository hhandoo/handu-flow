"""Test a built handu-flow conda package with Spark, in a new conda environment.

    python scripts/test_conda_package.py CHANNEL VERSION [PYTEST_TARGET ...]

CHANNEL is the output folder of rattler-build, or a channel such as an Anaconda.org user name.
The environment gets the package the way the documentation tells people to install it: handu-flow
and Java from conda, then PySpark and delta-spark through the ``spark`` extra. It then runs
``smoke_installed.py`` and the given tests, by default the unit and end-to-end ones.

Everything runs in a temporary copy of the repository's tracked files without ``src``, so the
tests can only import the installed package. Needs Git and micromamba, mamba or conda.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
DEFAULT_TESTS = ["tests/unit", "tests/integration/orchestrator/end_to_end"]
IS_THE_CONDA_PACKAGE = """
import importlib.metadata, pathlib, sys
import handuflow
package = importlib.metadata.distribution("handu-flow")
where = pathlib.Path(handuflow.__file__).resolve()
assert package.version == handuflow.__version__ == sys.argv[1], (package.version, sys.argv[1])
assert package.read_text("INSTALLER").strip() == "conda", "pip replaced the conda package"
assert where.is_relative_to(pathlib.Path(sys.prefix).resolve()), where
print("testing", where)
"""


def conda_program() -> str:
    for variable in ("MAMBA_EXE", "CONDA_EXE"):
        if os.environ.get(variable):
            return os.environ[variable]
    for name in ("micromamba", "mamba", "conda"):
        if found := shutil.which(name):
            return found
    raise SystemExit("micromamba, mamba or conda is needed")


def copy_without_source(target: Path) -> None:
    listed = subprocess.run(
        ["git", "ls-files", "-z"], cwd=REPO, check=True, capture_output=True, text=True
    )
    for name in filter(None, listed.stdout.split("\0")):
        if not name.startswith("src/") and (REPO / name).is_file():
            (target / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(REPO / name, target / name)


def main() -> None:
    if len(sys.argv) < 3:
        raise SystemExit(__doc__)
    channel, version, *tests = sys.argv[1:]
    if Path(channel).is_dir():
        channel = Path(channel).resolve().as_uri()
    python_version = os.environ.get("HF_CONDA_PYTHON", "3.13")

    with tempfile.TemporaryDirectory(prefix="handu-flow-conda-") as folder:
        prefix = Path(folder, "env")
        checkout = Path(folder, "checkout")
        checkout.mkdir()
        copy_without_source(checkout)

        env = {
            name: value
            for name, value in os.environ.items()
            if name not in ("PYTHONPATH", "PYTHONHOME", "SPARK_HOME", "VIRTUAL_ENV")
        }
        env["PYTHONNOUSERSITE"] = "1"

        def run(*command: str) -> None:
            print("+", *command, flush=True)
            subprocess.run(command, cwd=checkout, env=env, check=True)

        channels = ["--override-channels", "-c", channel, "-c", "conda-forge"]
        packages = [f"python={python_version}", f"handu-flow={version}", "openjdk=21", "pip"]
        run(conda_program(), "create", "--yes", "--prefix", str(prefix), *channels, *packages)

        python = str(prefix / "bin" / "python")
        env["PATH"] = f"{prefix / 'bin'}{os.pathsep}{env['PATH']}"
        env["JAVA_HOME"] = str(prefix / "lib" / "jvm")
        run(python, "-m", "pip", "install", "--quiet", "handu-flow[spark,test]")
        run(python, "-m", "pip", "check")
        run(python, "-c", IS_THE_CONDA_PACKAGE, version)
        run(python, "scripts/smoke_installed.py", version)
        run(python, "-m", "pytest", "-p", "no:cacheprovider", "-q", *(tests or DEFAULT_TESTS))
    print(f"handu-flow {version} from {channel} works on Python {python_version}")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(f"failed with exit code {error.returncode}") from None
