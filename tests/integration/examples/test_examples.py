"""The programs in examples/ run, each in a process and a folder of its own.

Of a cloud notebook only the cells marked ``# library:`` can run here. All notebooks share
them (tests/unit/test_example_files.py), so one is run.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
BASICS = ROOT / "examples" / "basics"
SCRIPTS = sorted(path.name for path in BASICS.glob("0*.py"))
RUN_NOTEBOOK = """
import json, sys
from pathlib import Path
from local_setup import spark_and_project

cells = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))["cells"]
with spark_and_project({}) as (spark, project):
    home = project.parent
    names = {"spark": spark, "CATALOG": "spark_catalog"}
    names |= {"PROJECT": str(home / "kept" / "project"), "WORK": str(home / "work")}
    for cell in cells:
        text = "".join(cell["source"])
        if cell["cell_type"] == "code" and text.startswith("# library:"):
            exec(compile(text, "cell", "exec"), names)
    assert names["first"].success and names["second"].success and names["third"].success
    assert names["check"].restorable and names["held"].error_code == "HF-RESTORE-001"
    rows = spark.table("curated.customers").orderBy("customer_id").collect()
    assert [(row.customer_id, row.city) for row in rows] == [(1, "Oslo"), (3, "Bern")]
    kept = home / "kept" / "project"
    assert len(list(kept.glob("outbound/*/*/load_report.html"))) == 4, "one for each run"
    assert list(kept.glob("logs/**/*.log"))
"""


def _run(arguments: list[str], folder: Path) -> None:
    path = os.pathsep.join([str(ROOT / "src"), str(BASICS)])
    result = subprocess.run(
        [sys.executable, *arguments],
        cwd=folder,
        env={**os.environ, "PYTHONPATH": path},
        capture_output=True,
        text=True,
        timeout=900,
        check=False,
    )
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-4000:]


def test_there_are_examples() -> None:
    assert len(SCRIPTS) == 5


@pytest.mark.parametrize("name", SCRIPTS)
def test_a_basic_example(name: str, tmp_path: Path) -> None:
    _run([str(BASICS / name)], tmp_path)


def test_the_library_cells_of_a_cloud_notebook(tmp_path: Path) -> None:
    notebook = ROOT / "examples" / "cloud" / "azure_databricks.ipynb"
    assert json.loads(notebook.read_text(encoding="utf-8"))["cells"]
    _run(["-c", RUN_NOTEBOOK, str(notebook)], tmp_path)
