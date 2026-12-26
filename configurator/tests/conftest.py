from __future__ import annotations

import json
import shutil
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from handuflow_configurator.app import App
from handuflow_configurator.project import DATA_FOLDER_VARIABLE

REPOSITORY = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def data_folder(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path_factory.mktemp("data")
    monkeypatch.setenv(DATA_FOLDER_VARIABLE, str(folder))
    return folder


@pytest.fixture
def example(tmp_path: Path) -> Path:
    """A copy of examples/handuflow_dir (three feeds), with LF line ends.

    Git on Windows may check the files out with CRLF; tests that need CRLF write it.
    """

    own_runs = shutil.ignore_patterns("logs", "outbound")  # left by running the example here
    source = REPOSITORY / "examples" / "handuflow_dir"
    folder = Path(shutil.copytree(source, tmp_path / "project", ignore=own_runs))
    for file in folder.rglob("*"):
        if file.suffix in {".ini", ".yml", ".yaml", ".sql"}:
            file.write_bytes(file.read_bytes().replace(b"\r\n", b"\n"))
    return folder


def link_folder(link: Path, target: Path) -> None:
    """A folder link; on Windows a junction, which needs no special right."""

    if sys.platform == "win32":
        import _winapi

        _winapi.CreateJunction(str(target), str(link))
    else:
        link.symlink_to(target)


FEED_A = "feed_configuration/scenario_parallel/a.yml"


@pytest.fixture
def call(example: Path) -> Callable[..., Any]:
    """Send commands as the page does, with ``example`` open."""

    app = App(folder=str(example))

    def send(command: str, /, **arguments: Any) -> Any:
        answer = json.loads(app.call(command, json.dumps(arguments)))
        if not answer["ok"]:
            raise CommandError(answer["code"], answer["message"])
        return answer["result"]

    send("start")
    return send


def of(opened: dict[str, Any], **more: Any) -> dict[str, Any]:
    """The arguments that say which opened file a command is for."""

    return {"file": opened["file"], "id": opened["id"], "text": opened["text"], **more}


class CommandError(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
