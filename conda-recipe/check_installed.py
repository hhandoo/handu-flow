"""Check an installed handu-flow conda package that has no Spark next to it.

    python check_installed.py EXPECTED_VERSION

rattler-build runs this in a new environment that holds the package and its dependencies.
"""

from __future__ import annotations

import importlib.metadata
import importlib.util
import subprocess
import sys
from pathlib import Path


def main() -> None:
    expected = sys.argv[1]
    distribution = importlib.metadata.distribution("handu-flow")
    assert distribution.version == expected, (distribution.version, expected)
    assert distribution.metadata["Name"] == "handu-flow"
    assert distribution.metadata["License-Expression"] == "MIT"
    assert distribution.read_text("INSTALLER").strip() == "conda"
    assert distribution.read_text("direct_url.json") is None, "holds a path of the build computer"
    assert importlib.metadata.version("PyYAML").split(".")[0] == "6"

    spec = importlib.util.find_spec("handuflow")
    assert spec is not None and spec.origin is not None
    package = Path(spec.origin).resolve().parent
    # In this environment, not in a source checkout.
    assert package.is_relative_to(Path(sys.prefix).resolve()), package
    assert package.parent.name == "site-packages", package
    assert f"'{expected}'" in (package / "_version.py").read_text(encoding="utf-8")

    subprocess.run([sys.executable, "-m", "pip", "check"], check=True)

    for module in ("pyspark", "delta"):
        assert importlib.util.find_spec(module) is None, f"{module} was installed too"
    # Without Spark the import must say what to install.
    result = subprocess.run(
        [sys.executable, "-c", "import handuflow"], capture_output=True, text=True, check=False
    )
    assert result.returncode != 0
    assert 'pip install "handu-flow[spark]"' in result.stderr, result.stderr
    print(f"handu-flow {expected} is installed correctly in {package}")


if __name__ == "__main__":
    main()
