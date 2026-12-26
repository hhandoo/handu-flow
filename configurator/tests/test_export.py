"""Export zip: exactly the configuration, whole or not at all, and a usable project."""

from __future__ import annotations

import json
import os
import sys
import zipfile
from pathlib import Path
from typing import Any

import pytest
from conftest import FEED_A, link_folder

from handuflow_configurator import engine, export
from handuflow_configurator.app import App
from handuflow_configurator.project import Project, ProjectError


def names(path: Path) -> list[str]:
    with zipfile.ZipFile(path) as archive:
        return archive.namelist()


def test_the_zip_unpacks_to_an_equal_valid_project(example: Path, tmp_path: Path) -> None:
    (example / "sql").mkdir()
    (example / "sql" / "recent.sql").write_bytes(b"SELECT 1\r\n")
    target = tmp_path / "out.zip"
    done = export.export_zip(Project(example), target)
    assert done.path == target and done.skipped_links == []
    unpacked = tmp_path / "unpacked"
    with zipfile.ZipFile(target) as archive:
        archive.extractall(unpacked)
    copy = unpacked / "project"
    everything = {p.relative_to(example).as_posix() for p in example.rglob("*") if p.is_file()}
    assert set(done.files) == everything >= {"config.ini", FEED_A, "sql/recent.sql"}
    for name in done.files:
        assert (copy / name).read_bytes() == (example / name).read_bytes(), name
    assert engine.validate(copy).to_dict()["ok"]


def test_runs_and_hidden_files_are_left_out(example: Path, tmp_path: Path) -> None:
    config = example / "config.ini"
    text = config.read_text().replace("log_directory_name=logs", "log_directory_name=var/runs")
    assert "var/runs" in text
    config.write_text(text)
    for name in (
        "var/runs/2026/x.txt", "outbound/2026-01-01/r/load_report.html", ".env", ".git/config",
        "old_reports/2026-01-01/r/load_report.json", "old_logs/hf.log", "var/kept.sql",
    ):  # fmt: skip
        path = example / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("x")
    files = export.export_zip(Project(example), tmp_path / "out.zip").files
    assert "var/kept.sql" in files
    assert not [n for n in files if n.startswith((".", "var/runs", "outbound", "old_"))]


@pytest.mark.parametrize("folder", ["./logs", "logs/", "logs//app", "logs\\app", "Logs"])
def test_no_log_is_exported_however_its_folder_is_written(
    example: Path, tmp_path: Path, folder: str
) -> None:
    config = example / "config.ini"
    config.write_text(
        config.read_text().replace("log_directory_name=logs", f"log_directory_name={folder}")
    )
    for name in ("logs/app/a.txt", "logs/app/hf_log.log.2", "earlier/hf_log.log.1"):
        (example / name).parent.mkdir(parents=True, exist_ok=True)
        (example / name).write_text("secret")
    files = export.export_zip(Project(example), tmp_path / "out.zip").files
    assert not [name for name in files if name.startswith(("logs", "earlier"))]


def test_no_configuration_is_missing_wherever_it_lies(example: Path, tmp_path: Path) -> None:
    """Logs in the feed folder and SQL in the report folder: odd, but handu-flow accepts it."""

    config = example / "config.ini"
    text = config.read_text()
    config.write_text(text.replace("name=logs", "name=feed_configuration"))
    for name in ("outbound/orders.sql", "outbound/notes.txt", "feed_configuration/hf.log"):
        (example / name).parent.mkdir(exist_ok=True)
        (example / name).write_text("SELECT 1")
    files = export.export_zip(Project(example), tmp_path / "out.zip").files
    assert {FEED_A, "outbound/orders.sql"} <= set(files)
    assert not {"outbound/notes.txt", "feed_configuration/hf.log"} & set(files)
    text = config.read_text()
    for off in ("false", "No", "off", "0"):  # every spelling handu-flow accepts
        config.write_text(f"{text}\n[OUTBOUND]\nenabled={off}\n")
        assert "outbound/notes.txt" in export.configuration_files(Project(example))[0], off


def test_links_out_of_the_folder_are_reported_not_exported(example: Path, tmp_path: Path) -> None:
    outside = tmp_path / "secret"
    outside.mkdir()
    (outside / "secret.yml").write_text("x")
    link_folder(example / "feed_configuration" / "linked", outside)
    link_folder(example / "feed_configuration" / "loop", example / "feed_configuration")
    done = export.export_zip(Project(example), tmp_path / "out.zip")
    assert set(done.skipped_links) == {"feed_configuration/linked", "feed_configuration/loop"}
    assert not [name for name in names(done.path) if "secret" in name or "loop" in name]


def test_nothing_is_written_into_the_project(example: Path) -> None:
    before = sorted(example.rglob("*"))
    for target in (example / "out.zip", example / "feed_configuration" / "out.zip"):
        with pytest.raises(ProjectError, match="outside the project folder"):
            export.export_zip(Project(example), target)
    assert sorted(example.rglob("*")) == before


def test_a_failed_export_keeps_the_old_zip_and_leaves_no_rest(
    example: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "out"
    folder.mkdir()
    target = folder / "out.zip"
    target.write_bytes(b"old")

    def full(*args: Any, **kwargs: Any) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(zipfile.ZipFile, "writestr", full)
    with pytest.raises(ProjectError, match="No space left"):
        export.export_zip(Project(example), target)
    assert target.read_bytes() == b"old" and list(folder.iterdir()) == [target]


def test_a_folder_with_data_is_refused(
    example: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(export, "MAX_EXPORT_BYTES", 10)
    with pytest.raises(ProjectError, match="more than 100 MB"):
        export.export_zip(Project(example), tmp_path / "out.zip")
    assert not (tmp_path / "out.zip").exists()


@pytest.mark.parametrize("stamp", [0, 5_000_000_000])
def test_any_file_time_works(example: Path, tmp_path: Path, stamp: int) -> None:
    os.utime(example / "config.ini", (stamp, stamp))
    assert "config.ini" in export.export_zip(Project(example), tmp_path / "out.zip").files


def test_a_broken_config_can_be_exported(example: Path, tmp_path: Path) -> None:
    (example / "config.ini").write_bytes(b"\xff not an ini")
    assert "config.ini" in export.export_zip(Project(example), tmp_path / "out.zip").files


def send(app: App, command: str, **arguments: Any) -> Any:
    return json.loads(app.call(command, json.dumps(arguments)))


def test_the_command_adds_the_ending_and_never_replaces_unasked(
    example: Path, tmp_path: Path
) -> None:
    app = App(folder=str(example))
    where = {"folder": str(tmp_path), "name": "mine"}
    assert send(app, "export", **where)["message"] == "Open a folder first."
    send(app, "start")
    result = send(app, "export", **where)["result"]
    target = tmp_path / "mine.zip"
    assert result["path"] == str(target) and result["files"] == len(names(target))
    target.write_bytes(b"theirs")
    again = send(app, "export", **where)
    assert again["code"] == "exists" and target.read_bytes() == b"theirs"
    assert send(app, "export", **where, replace=True)["ok"] and len(names(target)) > 1


@pytest.mark.parametrize("name", ["", " ", "..", "a/b", "a\\b", "x:y", "a\nb"])
def test_the_name_of_the_zip_is_a_name(example: Path, tmp_path: Path, name: str) -> None:
    app = App(folder=str(example))
    send(app, "start")
    before = sorted(tmp_path.rglob("*"))
    assert "cannot be a name" in send(app, "export", folder=str(tmp_path), name=name)["message"]
    assert sorted(tmp_path.rglob("*")) == before


@pytest.mark.skipif(sys.platform == "win32" or os.geteuid() == 0, reason="needs file permissions")
def test_an_unreadable_file_stops_the_export(example: Path, tmp_path: Path) -> None:
    (example / FEED_A).chmod(0)
    with pytest.raises(ProjectError, match="Permission denied"):
        export.export_zip(Project(example), tmp_path / "out.zip")
    assert not (tmp_path / "out.zip").exists()
