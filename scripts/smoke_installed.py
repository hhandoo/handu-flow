"""Smoke-test an installed handu-flow (run from outside the repository checkout).

    python scripts/smoke_installed.py [expected_version]

Checks the distribution metadata, that the import resolves to the installed package
(not a source checkout), that every public name resolves and, when Java is available,
that the example project runs end to end on a tiny local table.
"""

from __future__ import annotations

import importlib.metadata
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


def main() -> int:
    expected = sys.argv[1] if len(sys.argv) > 1 else None
    version = importlib.metadata.version("handu-flow")
    print(f"installed handu-flow {version}")
    if expected and version != expected:
        print(f"expected version {expected}", file=sys.stderr)
        return 1

    import handuflow

    location = Path(handuflow.__file__).resolve()
    print(f"imported from {location}")
    if "site-packages" not in location.parts:
        print("handuflow was not imported from site-packages", file=sys.stderr)
        return 1
    missing = [name for name in handuflow.__all__ if not hasattr(handuflow, name)]
    if missing:
        print(f"unresolved public names: {missing}", file=sys.stderr)
        return 1
    if handuflow.__version__ != version:
        print(f"__version__ {handuflow.__version__} != {version}", file=sys.stderr)
        return 1

    example = Path(__file__).resolve().parents[1] / "examples" / "run_example.py"
    if shutil.which("java") and example.exists():
        print("running the example project end to end")
        # A fresh working directory, so no metastore or warehouse from an earlier run is reused.
        with tempfile.TemporaryDirectory(prefix="handu-flow-smoke-") as workdir:
            return subprocess.run(
                [sys.executable, str(example)], cwd=workdir, check=False
            ).returncode
    print("java or examples/ not available; skipped the end-to-end example")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
