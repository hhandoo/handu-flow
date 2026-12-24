"""Describe a release by the library versions it was tested with.

    <venv>/bin/python scripts/release_label.py OUTPUT_DIR

Run it with the Python of the environment the release was smoke-tested in: the versions
are read from what is installed there, never typed by hand. PyPI does not allow
library versions in a file name or version number, so they go into the GitHub Release:

- ``title.txt``: ``handu-flow 1.1.0 (Spark 4.3.0, Delta 4.5.0, Java 21, Python 3.13)``
- ``compatibility.md``: a table that is put above the release notes
- ``handu-flow-1.1.0-spark-4.3.0-delta-4.5.0-java-21-python-3.13.txt``: the exact
  versions, to use as a pip constraints file
"""

from __future__ import annotations

import importlib.metadata
import re
import subprocess
import sys
from pathlib import Path


def java_major(version_output: str) -> str:
    """The Java major version in the output of ``java -version``."""
    match = re.search(r'version "(?:1\.)?(\d+)', version_output)
    if match is None:
        raise ValueError(f"no Java version in {version_output!r}")
    return match.group(1)


def describe(installed: dict[str, str], java: str, python: str) -> dict[str, str]:
    """File name -> content for one release. ``installed``: distribution -> version."""
    version = installed["handu-flow"]
    spark, delta, yaml = (installed[name] for name in ("pyspark", "delta-spark", "pyyaml"))
    pins = f"handu-flow-{version}-spark-{spark}-delta-{delta}-java-{java}-python-{python}.txt"
    libraries = sorted((n, v) for n, v in installed.items() if n not in ("handu-flow", "pip"))
    return {
        "title.txt": (
            f"handu-flow {version} (Spark {spark}, Delta {delta}, Java {java}, Python {python})\n"
        ),
        "compatibility.md": (
            "**Tested with**\n\n"
            "| Spark | Delta Lake | Java | Python | PyYAML |\n"
            "|---|---|---|---|---|\n"
            f"| {spark} | {delta} | {java} | {python} | {yaml} |\n\n"
            "Install exactly these versions with the attached file:\n\n"
            f'```bash\npip install "handu-flow[spark]=={version}" -c {pins}\n```\n\n'
        ),
        pins: "".join(f"{name}=={number}\n" for name, number in libraries),
    }


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    installed = {
        re.sub(r"[-_.]+", "-", dist.metadata["Name"]).lower(): dist.version
        for dist in importlib.metadata.distributions()
    }
    java = subprocess.run(["java", "-version"], capture_output=True, text=True, check=True)
    python = f"{sys.version_info.major}.{sys.version_info.minor}"
    output = Path(sys.argv[1])
    output.mkdir(parents=True, exist_ok=True)
    for name, content in describe(installed, java_major(java.stderr + java.stdout), python).items():
        (output / name).write_text(content, encoding="utf-8")
        print(f"{output / name}\n{content}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
