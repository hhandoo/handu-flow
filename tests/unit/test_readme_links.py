"""README.md is also the project page on PyPI, where a relative link leads nowhere."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
REPOSITORY = "https://github.com/hhandoo/handu-flow/blob/main/"
# Not part of the source distribution, whose tests run without them.
PRUNED = ("artifacts/", "configurator/", "examples/")


def test_every_link_of_the_readme_is_absolute_and_names_a_file() -> None:
    text = (ROOT / "README.md").read_text(encoding="utf-8")
    links = re.findall(r"\]\(([^)\s]+)\)", text) + re.findall(r'(?:src|href)="([^"]+)"', text)
    assert links
    assert [link for link in links if not link.startswith(("https://", "#", "mailto:"))] == []
    names = {link.removeprefix(REPOSITORY).split("#")[0] for link in links if REPOSITORY in link}
    assert names
    missing = [name for name in sorted(names) if not (ROOT / name).exists()]
    assert [
        name for name in missing if (ROOT / ".git").exists() or not name.startswith(PRUNED)
    ] == []
