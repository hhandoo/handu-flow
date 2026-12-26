"""The cloud notebooks: well formed, without outputs, and alike where they can be."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

CLOUD = Path(__file__).resolve().parents[2] / "examples" / "cloud"
NOTEBOOKS = sorted(CLOUD.glob("*.ipynb"))
if not CLOUD.exists():
    pytest.skip("examples/ is not in the source distribution", allow_module_level=True)


def _code(notebook: Path) -> list[str]:
    cells = json.loads(notebook.read_text(encoding="utf-8"))["cells"]
    return ["".join(cell["source"]) for cell in cells if cell["cell_type"] == "code"]


def _library(notebook: Path) -> list[str]:
    return [text for text in _code(notebook) if text.startswith("# library:")]


@pytest.mark.parametrize("notebook", NOTEBOOKS, ids=lambda path: path.stem)
def test_a_notebook_is_well_formed(notebook: Path) -> None:
    data = json.loads(notebook.read_text(encoding="utf-8"))
    assert data["nbformat"] == 4
    assert "yet.**" in "".join(data["cells"][0]["source"]), "says that it was not run there"
    for cell in data["cells"]:
        assert not cell.get("outputs") and cell.get("execution_count") is None
    for text in _code(notebook):
        assert text.startswith(("# library:", "# platform")), text[:60]
        plain = [line for line in text.splitlines() if not line.startswith("%")]
        compile("\n".join(plain), notebook.name, "exec")


def test_all_notebooks_share_the_library_cells() -> None:
    """tests/integration/examples runs those of one notebook."""

    assert len(NOTEBOOKS) == 4
    cells = [_library(notebook) for notebook in NOTEBOOKS]
    assert len(cells[0]) == 7
    assert all(other == cells[0] for other in cells)
