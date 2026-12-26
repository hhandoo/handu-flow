"""Commands of the page: saving, conflicts, folder limits, hostile content, start time."""

from __future__ import annotations

import importlib.util
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path, PureWindowsPath
from types import SimpleNamespace
from typing import Any

import pytest
from conftest import FEED_A, REPOSITORY, CommandError, link_folder, of

from handuflow_configurator import engine
from handuflow_configurator import project as project_module
from handuflow_configurator import window as window_module
from handuflow_configurator.app import App, _from_page, diff, keep_line_ends, page, visible
from handuflow_configurator.project import ConflictError, Project, ProjectError, digest

Call = Callable[..., Any]
real_gmtime = time.gmtime
HOURS = {"$": "number", "text": "200"}


def edit_hours(call: Call) -> dict[str, Any]:
    opened = call("open_file", file=FEED_A)
    opened["model"]["feed_meta"]["vacuum_hours"] = HOURS
    return opened | call("review", **of(opened, model=opened["model"]))


def save(call: Call, review: dict[str, Any], **other: Any) -> Any:
    keys = {"file": review["file"], "id": review["id"], "token": review["token"]}
    return call("save", **keys | other)


def test_review_then_save_writes_exactly_the_diff(
    call: Call, example: Path, data_folder: Path
) -> None:
    before = (example / FEED_A).read_bytes()
    os.chmod(example / FEED_A, 0o640)
    review = edit_hours(call)
    assert (example / FEED_A).read_bytes() == before
    changed = [(row["kind"], row["text"]) for row in review["diff"] if row["kind"] != "same"]
    assert changed == [("removed", "  vacuum_hours: 168"), ("added", "  vacuum_hours: 200")]

    saved = save(call, review)
    assert (example / FEED_A).read_bytes() == before.replace(b"168", b"200")
    if os.name == "posix":
        assert stat.S_IMODE((example / FEED_A).stat().st_mode) == 0o640
    assert saved["project"]["report"]["ok"]
    assert not saved["opened"]["changed"]
    # The backup is outside the project, whose folder rules would reject it.
    backup = Path(saved["backup"])
    assert backup.read_bytes() == before
    assert backup.is_relative_to(data_folder)
    assert sorted(p.name for p in (example / FEED_A).parent.iterdir()) == [
        "a.yml",
        "b.yml",
        "c.yml",
    ]


def test_a_review_can_be_saved_once_and_only_the_last_one(call: Call) -> None:
    first = edit_hours(call)
    second = edit_hours(call)
    with pytest.raises(CommandError):
        save(call, second, token=first["token"])
    save(call, second)
    with pytest.raises(CommandError):
        save(call, second)


def test_a_change_on_disk_blocks_saving(call: Call, example: Path) -> None:
    review = edit_hours(call)
    path = example / FEED_A
    path.write_text(path.read_text() + "# someone else\n")
    theirs = path.read_bytes()
    assert call("check", file=FEED_A, id=review["id"], text="a: 1")["changed_on_disk"]
    with pytest.raises(CommandError) as error:
        save(call, review)
    assert error.value.code == "conflict"
    assert path.read_bytes() == theirs


def test_conflicts_and_failures_leave_the_file_alone(
    example: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = Project(example)
    old = project.read(FEED_A)
    assert old is not None
    with pytest.raises(ConflictError):
        project.save(FEED_A, b"new", digest(b"other"))
    with pytest.raises(ConflictError):
        project.save(FEED_A, b"new", None)  # opened as a new file, but it exists

    # Changed between the backup and the replacement.
    def interfere(source: Any) -> None:
        (example / FEED_A).write_bytes(b"theirs")

    with monkeypatch.context() as patch:
        patch.setattr(project_module.os, "fsync", interfere)
        with pytest.raises(ConflictError):
            project.save(FEED_A, b"new", digest(old))
    assert project.read(FEED_A) == b"theirs"

    def fail(*args: Any) -> None:
        raise OSError(28, "No space left on device")

    for function, name, expected in (
        ("replace", FEED_A, digest(b"theirs")),
        ("fsync", FEED_A, digest(b"theirs")),
        ("fsync", "feed_configuration/n/m/x.yml", None),
    ):
        with monkeypatch.context() as patch:
            patch.setattr(project_module.os, function, fail)
            with pytest.raises(ProjectError, match="No space"):
                project.save(name, b"new", expected)
    assert project.read(FEED_A) == b"theirs"
    assert not list(example.rglob("*.tmp"))
    assert not (example / "feed_configuration" / "n").exists()


def test_only_the_newest_backups_are_kept(example: Path, data_folder: Path) -> None:
    project = Project(example)
    for number in range(project_module.KEPT_BACKUPS + 5):
        project.save(FEED_A, str(number).encode(), digest(project.read(FEED_A)))
    kept = sorted(p.read_bytes() for p in data_folder.rglob("*.yml") if p.is_file())
    assert len(kept) == project_module.KEPT_BACKUPS
    assert b"23" in kept


@pytest.mark.parametrize(
    "name",
    ["/etc/passwd", "../x.yml", "feed_configuration/../../x.yml",
     "feed_configuration/../config.ini",
     "feed_configuration\\..\\x.yml", "C:/x.yml", "feed_configuration/a.yml:stream.yml", "x.yml",
     "feed_configuration/a.txt", "feed_configuration//a.yml", "feed_configuration/ /a.yml",
     "feed_configuration/a\x00.yml", "sql/x.sql", "", "feed_configuration/x. /a.yml",
     "//server/share/x.yml"],
)  # fmt: skip
def test_other_paths_are_refused(call: Call, example: Path, name: str) -> None:
    with pytest.raises(CommandError):
        call("open_file", file=name)
    with pytest.raises(ProjectError):
        Project(example).save(name, b"x", None)


def test_folder_links_out_of_the_folder_are_refused(example: Path, tmp_path: Path) -> None:
    secret = tmp_path / "secret.yml"
    secret.write_text("password: x\n")
    link_folder(example / "feed_configuration" / "outdir", tmp_path)
    for name in ("secret.yml", "new.yml"):
        with pytest.raises(ProjectError):
            Project(example).read(f"feed_configuration/outdir/{name}")
        with pytest.raises(ProjectError):
            Project(example).save(f"feed_configuration/outdir/{name}", b"x", None)
    assert secret.read_text() == "password: x\n"
    assert not (tmp_path / "new.yml").exists()


def test_file_links_are_followed_only_inside_the_folder(example: Path, tmp_path: Path) -> None:
    secret = tmp_path / "secret.yml"
    secret.write_text("password: x\n")
    feeds = example / "feed_configuration"
    try:
        (feeds / "out.yml").symlink_to(secret)
    except OSError:
        pytest.skip("this Windows account may not create file links")
    (feeds / "in.yml").symlink_to(example / FEED_A)
    project = Project(example)
    with pytest.raises(ProjectError):
        project.read("feed_configuration/out.yml")
    with pytest.raises(ProjectError):
        project.save("feed_configuration/out.yml", b"x", None)
    old = project.read("feed_configuration/in.yml")
    project.save("feed_configuration/in.yml", b"a: 1\n", digest(old))
    assert (feeds / "in.yml").is_symlink()
    assert (example / FEED_A).read_bytes() == b"a: 1\n"
    assert secret.read_text() == "password: x\n"


def test_new_project_and_new_feed(tmp_path: Path) -> None:
    folder = tmp_path / "fresh"
    folder.mkdir()
    app = App()

    def call(command: str, **arguments: Any) -> Any:
        answer = json.loads(app.call(command, json.dumps(arguments)))
        assert answer["ok"], answer
        return answer["result"]

    assert call("create_project", path=str(folder))["report"]["ok"]
    opened = call("new_feed", folder="sales", name="orders")
    assert opened["new"] and opened["report"]["ok"]
    assert not (folder / "feed_configuration" / "sales").exists()
    review = opened | call("review", **of(opened, model=opened["model"]))
    assert {row["kind"] for row in review["diff"]} == {"added"}
    saved = save(call, review)
    assert len(saved["project"]["feeds"]) == 2
    again = app.call("create_project", json.dumps({"path": str(folder)}))
    assert not json.loads(again)["ok"]  # it holds a project now


def test_text_edits_carry_over_to_the_form(call: Call, example: Path) -> None:
    opened = call("open_file", file=FEED_A)
    text = opened["text"]
    typed = call("check", **of(opened, text="# new comment\n" + text))
    typed["model"]["feed_meta"]["vacuum_hours"] = HOURS
    result = call("review", **of(opened, text=typed["text"], model=typed["model"]))["text"]
    assert result == "# new comment\n" + text.replace("168", "200")


def test_line_endings_survive_a_text_edit(call: Call, example: Path) -> None:
    path = example / FEED_A
    path.write_bytes(path.read_bytes().replace(b"\n", b"\r\n"))
    opened = call("open_file", file=FEED_A)
    text = opened["text"].replace("\r\n", "\n")  # as a text area does
    review = opened | call("review", **of(opened, text=text.replace("168", "200")))
    assert [r["kind"] for r in review["diff"] if r["kind"] != "same"] == ["removed", "added"]
    save(call, review)
    assert path.read_bytes().count(b"\r\n") == path.read_bytes().count(b"\n")


HOSTILE = "</script><img src=x onerror=alert(1)>\"'`${1}\u202e\u2028\\u0022__proto__"


def test_hostile_text_is_only_data(call: Call, example: Path) -> None:
    path = example / FEED_A
    path.write_text(path.read_text().replace('"a"', json.dumps(HOSTILE)), encoding="utf-8")
    raw = App(folder=str(example)).call("start")
    assert raw.isascii()  # no character the bridge could misread
    opened = call("open_file", file=FEED_A)
    assert opened["model"]["feed_meta"]["unique_identifier"] == HOSTILE
    assert visible("a\u202eb\x1b") == "a⟦U+202E⟧b⟦U+001B⟧"
    rows = diff("", f"x: {HOSTILE}\n")
    assert "\u202e" not in rows[0]["text"] and len(rows) == 1


def test_the_page_builds_no_html_from_data_and_loads_nothing() -> None:
    script = (Path(project_module.__file__).parent / "ui" / "app.js").read_text(encoding="utf-8")
    for way in ("innerHTML", "outerHTML", "insertAdjacent", "document.write", "eval(", "Function(",
                "fetch(", "XMLHttp", "WebSocket", "localStorage"):  # fmt: skip
        assert way not in script
    whole = page()
    assert "default-src 'none'" in whole and "{{" not in whole
    assert "http://" not in whole and "https://" not in whole


def test_exact_diff_shows_a_missing_last_line_break() -> None:
    rows = diff("a\nb", "a\nb\n")
    assert [(r["kind"], r["text"], r["note"]) for r in rows[1:]] == [
        ("removed", "b", "no line break at the end"),
        ("added", "b", ""),
    ]


def test_unknown_commands_and_bad_arguments_get_an_answer(call: Call) -> None:
    app = App()
    for command, payload in (("_open", "{}"), ("open_file", "{"), ("open_file", '{"x": 1}')):
        assert not json.loads(app.call(command, payload))["ok"]


def test_deep_or_repeated_yaml_does_not_hang(call: Call, example: Path) -> None:
    path = example / FEED_A
    path.write_text("a: " + "[" * 5000)
    assert call("open_file", file=FEED_A)["form_blocker"]
    lines = ["a0: &a0 [x, x]"] + [f"a{n}: &a{n} [*a{n - 1}, *a{n - 1}]" for n in range(1, 40)]
    path.write_text("\n".join(lines))
    assert "anchors" in call("open_file", file=FEED_A)["form_blocker"]


def test_self_test_and_start_time(tmp_path: Path) -> None:
    """The whole start (without a window) stays far below a second of processor time."""

    if os.environ.get("HF_TEST_NEEDS_PYSPARK") and importlib.util.find_spec("webview") is None:
        pytest.skip("the job that compares with PySpark has no window library")
    target = tmp_path / "report.json"
    environment = {**os.environ, "PYTHONPATH": os.pathsep.join(
        [str(REPOSITORY / "configurator"), str(REPOSITORY / "src")])}  # fmt: skip
    before = os.times()
    subprocess.run([sys.executable, "-m", "handuflow_configurator", "--self-test", str(target)],
                   env=environment, check=True)  # fmt: skip
    after = os.times()
    used = after.children_user + after.children_system
    used -= before.children_user + before.children_system
    report = json.loads(target.read_text())
    assert report["ok"], report
    print(f"start: {report['total_ms']} ms elapsed, {used:.2f} s processor time")
    # Processor time, so that a busy machine does not fail the test.
    assert used < 3


FEED_B = FEED_A.replace("a.yml", "b.yml")


def test_a_command_for_another_file_is_refused(call: Call, example: Path) -> None:
    """Ctrl+S on A while B is being opened must never write A's values into B."""

    before = {name: (example / name).read_bytes() for name in (FEED_A, FEED_B)}
    a = call("open_file", file=FEED_A)
    b = call("open_file", file=FEED_B)
    for wrong in (
        of(a),
        of(a, model=a["model"]),
        of(a) | {"file": FEED_B},  # the right name with the id of another opening
        of(b) | {"file": FEED_A},
    ):
        for command in ("check", "review"):
            with pytest.raises(CommandError) as error:
                call(command, **wrong)
            assert error.value.code == "stale"
    review = b | call("review", **of(b, model=b["model"]))
    assert review["text"] == b["text"] and not review["changed"]
    for wrong in ({"file": FEED_A}, {"id": a["id"]}):
        with pytest.raises(CommandError):
            save(call, review, **wrong)
    # The same file opened again is another opening: its old values are out of date.
    again = call("open_file", file=FEED_B)
    with pytest.raises(CommandError):
        call("review", **of(b, model=b["model"]))
    assert again["id"] != b["id"]
    assert {name: (example / name).read_bytes() for name in before} == before


def test_a_failed_opening_keeps_the_open_file(
    call: Call, example: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    a = call("open_file", file=FEED_A)

    def fail(*args: Any) -> None:
        raise engine.EngineError("no")

    with monkeypatch.context() as patch:
        patch.setattr(engine, "validate", fail)
        with pytest.raises(CommandError):
            call("open_file", file=FEED_B)
    assert not call("check", **of(a))["changed"]
    (example / FEED_B).unlink()
    with pytest.raises(CommandError) as error:
        call("open_file", file=FEED_B)
    assert error.value.code == "missing"
    assert not call("check", **of(a))["changed"]


@pytest.mark.skipif(sys.platform == "win32", reason="links need rights on Windows")
def test_the_feed_list_beside_an_open_file_is_the_whole_one(example: Path) -> None:
    (example / "shared").mkdir()
    shutil.copy(example / FEED_A, example / "shared" / "x.yml")
    (example / "feed_configuration" / "linked").symlink_to("../shared")
    app = App(folder=str(example))

    def call(command: str, **arguments: Any) -> Any:
        return json.loads(app.call(command, json.dumps(arguments)))["result"]

    whole = call("start")["project"]["feeds"]
    assert "feed_configuration/linked/x.yml" in [feed["file"] for feed in whole]
    opened = call("open_file", file=FEED_A)
    assert call("check", **of(opened, text=opened["text"]), feeds=True)["feeds"] == whole
    fresh = call("new_feed", folder="n", name="draft")
    assert call("check", **of(fresh, text=fresh["text"]), feeds=True)["feeds"] == whole


def test_a_folder_with_other_files_can_get_a_project(tmp_path: Path, example: Path) -> None:
    """A fresh git repository: opening says how to go on, and that way works."""

    folder = tmp_path / "repository"
    (folder / ".git").mkdir(parents=True)
    (folder / "README.md").write_text("mine")
    app = App()

    def call(command: str, path: Path | None = None) -> Any:
        return json.loads(app.call(command, json.dumps({"path": str(path)} if path else None)))

    assert not call("create_here")["ok"]  # nothing was asked yet
    for command in ("open_folder", "create_project"):
        answer = call(command, folder)
        assert answer["code"] == "no_project" and "handuflow_dir" in answer["message"]
        assert sorted(p.name for p in folder.iterdir()) == [".git", "README.md"]
    project = call("create_here")["result"]
    assert project["report"]["ok"], project["report"]
    assert Path(project["folder"]) == folder / "handuflow_dir"
    assert (folder / "README.md").read_text() == "mine"
    call("open_folder", folder)
    assert "already exists" in call("create_here")["message"]

    # Feeds without config.ini: only config.ini is missing.
    feeds = tmp_path / "feeds"
    shutil.copytree(example / "feed_configuration", feeds / "feed_configuration")
    app = App()
    assert call("open_folder", feeds)["code"] == "no_project"
    project = call("create_here")["result"]
    assert project["report"]["ok"] and len(project["feeds"]) == 3


def test_backups_keep_their_order_when_the_clock_goes_back(
    example: Path, data_folder: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = Project(example)
    now = 1_800_000_000
    monkeypatch.setattr(project_module.time, "gmtime", lambda: real_gmtime(now))
    for number in range(project_module.KEPT_BACKUPS + 5):
        now -= 3600
        old = project.read(FEED_A)
        backup = project.save(FEED_A, str(number).encode(), digest(old)).backup
        assert backup is not None and backup.read_bytes() == old
    names = sorted(p.name for p in backup.parent.iterdir())
    assert len(names) == project_module.KEPT_BACKUPS and names[-1] == backup.name
    assert re.fullmatch(r"000025_[0-9]{8}T[0-9]{6}Z\.yml", backup.name)


def test_mixed_line_ends_survive_a_text_edit(call: Call, example: Path) -> None:
    path = example / FEED_A
    lines = path.read_bytes().split(b"\n")
    path.write_bytes(b"\r\n".join(lines[:4]) + b"\r\n" + b"\n".join(lines[4:]))
    opened = call("open_file", file=FEED_A)
    typed = opened["text"].replace("\r\n", "\n")
    assert not call("check", **of(opened, text=typed))["changed"]


def test_mixed_line_ends_stay_where_they_are() -> None:
    original = "a\r\nb\nc\r\nd\n"
    assert keep_line_ends(original, "a\nb\nc\nd\n") == original
    assert keep_line_ends(original, "a\nB\nc\nnew\nd\n") == "a\r\nB\r\nc\r\nnew\r\nd\n"
    assert keep_line_ends("a\nb", "a\nx") == "a\nx"
    assert keep_line_ends("a\r\nb", "a\nx\n") == "a\r\nx\r\n"
    assert keep_line_ends("", "a\nx\n") == "a\nx\n"


@pytest.mark.parametrize("text", ["1_000", "nan", "inf", "-Infinity", "1e999", "\u0661", "1 2", ""])
def test_only_plain_numbers_are_numbers(text: str) -> None:
    assert _from_page({"$": "number", "text": text}) == text


def test_plain_numbers() -> None:
    values = [
        _from_page({"$": "number", "text": text}) for text in ("12", "-1", "0.5", "1e3", ".5")
    ]
    assert values == [12, -1, 0.5, 1000.0, 0.5]


@pytest.mark.parametrize("extra", ['x: {1: a, "1": b}', 'x: {true: a, "True": b}', "x: {$: a}"])
def test_keys_the_page_cannot_tell_apart_block_the_form(
    call: Call, example: Path, extra: str
) -> None:
    path = example / FEED_A
    path.write_text(f"{path.read_text()}{extra}\n")
    opened = call("open_file", file=FEED_A)
    assert opened["model"] is None and "key" in opened["form_blocker"]


def test_only_the_first_navigation_is_allowed() -> None:
    """pywebview gives the bridge to every page it loads."""

    started: list[Any] = []
    completed: list[Any] = []

    class Browser:
        def on_navigation_completed(self, sender: Any, args: Any) -> None:
            completed.append(sender)

        def on_navigation_start(self, sender: Any, args: Any) -> None:
            started.append(sender)

    window_module.stay_on_first_page(Browser)
    browser, other = Browser(), Browser()
    events = [SimpleNamespace(Cancel=False, NavigationId=number) for number in range(4)]
    for number, event in enumerate(events[:3]):
        browser.on_navigation_start(number, event)
    other.on_navigation_start("other", events[3])
    assert [event.Cancel for event in events] == [False, True, True, False]
    assert started == [0, "other"]
    # Refused ones complete too, even before the first page does; the bridge is set up once.
    for number in (1, 0, 2):
        browser.on_navigation_completed(number, events[number])
    assert completed == [0]
    with pytest.raises(AttributeError):
        window_module.stay_on_first_page(object)


@pytest.mark.skipif(sys.platform != "win32", reason="the WebView2 library is only on Windows")
def test_pywebview_registers_the_guarded_method() -> None:
    import inspect

    from webview.platforms.edgechromium import EdgeChrome

    source = inspect.getsource(EdgeChrome.__init__)
    assert "NavigationStarting += self.on_navigation_start" in source
    assert "NavigationCompleted += self.on_navigation_completed" in source


def test_wsl_places() -> None:
    place = project_module.wsl_place
    path = r"\\wsl.localhost\Ubuntu\home\me\a b\x.yml"
    assert place(PureWindowsPath(path)) == ("Ubuntu", "/home/me/a b/x.yml")
    assert place(PureWindowsPath(r"\\wsl$\Debian\x")) == ("Debian", "/x")
    for host in ("wsl.localhost", "wsl$", "WSL.LOCALHOST"):
        long = "\\\\?\\UNC\\" + host + r"\Ubuntu\home\x.yml"
        assert place(PureWindowsPath(long)) == ("Ubuntu", "/home/x.yml")
    assert place(PureWindowsPath("\\\\?\\UNC\\server\\share\\x")) is None
    assert place(PureWindowsPath("\\\\?\\C:\\x")) is None
    assert place(PureWindowsPath(r"\\server\share\x")) is None
    assert place(PureWindowsPath(r"C:\x")) is None


def test_the_user_is_told_when_permissions_are_lost(
    call: Call, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert save(call, edit_hours(call))["note"] is None
    monkeypatch.setattr(project_module, "_copy_mode", lambda *_: False)
    opened = call("open_file", file=FEED_A)
    review = opened | call("review", **of(opened, text=opened["text"] + "\n"))
    assert "chmod" in save(call, review)["note"]


def test_chmod_in_wsl_cannot_hang(example: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A pipe would make Python wait without a limit after the time is up."""

    seen: dict[str, Any] = {}

    def run(command: list[str], **options: Any) -> Any:
        seen.update(options, command=command)
        raise subprocess.TimeoutExpired(command, options["timeout"])

    monkeypatch.setattr(project_module.subprocess, "CREATE_NO_WINDOW", 0, raising=False)
    monkeypatch.setattr(project_module.subprocess, "run", run)
    monkeypatch.setattr(project_module, "wsl_place", lambda path: ("Ubuntu", f"/{path.name}"))
    monkeypatch.setattr(project_module.sys, "platform", "win32")
    assert not project_module._copy_mode(example / FEED_A, example / FEED_A)
    assert seen["command"][-3:] == ["--reference=/a.yml", "--", "/a.yml"]
    assert "capture_output" not in seen
    assert seen["stdin"] == seen["stdout"] == seen["stderr"] == subprocess.DEVNULL


def test_unsaved_changes_are_known_during_a_slow_check(
    example: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    known: list[bool] = []
    app = App(on_dirty=known.append, folder=str(example))
    app.call("start")
    running, finish = threading.Event(), threading.Event()

    def slow(*args: Any) -> None:
        running.set()
        finish.wait(20)
        raise engine.EngineError("late")

    monkeypatch.setattr(engine, "validate", slow)
    check = threading.Thread(target=app.call, args=("refresh",))
    check.start()
    assert running.wait(20)
    dirty = threading.Thread(
        target=app.call, args=("dirty", '{"value": true, "number": 2}'), daemon=True
    )
    dirty.start()
    dirty.join(5)
    in_time = list(known)
    finish.set()
    check.join()
    dirty.join()
    assert in_time == [True]
    app.call("dirty", '{"value": false, "number": 1}')  # sent before, arrived after
    assert known == [True]
    app.call("dirty", '{"value": false, "number": 3}')
    assert known == [True, False]


@pytest.mark.parametrize("function", ["_opened", "_refresh"])
def test_a_problem_after_saving_is_not_a_failed_save(
    call: Call, example: Path, monkeypatch: pytest.MonkeyPatch, function: str
) -> None:
    review = edit_hours(call)

    def fail(*args: Any) -> None:
        raise ProjectError("cannot be read")

    with monkeypatch.context() as patch:
        patch.setattr(App, function, fail)
        saved = save(call, review)
    assert "cannot be read" in saved["problem"]
    assert Path(saved["backup"]).is_file()
    assert b"vacuum_hours: 200" in (example / FEED_A).read_bytes()
    # The page goes on with the new id, and the next save is no conflict.
    text = review["text"].replace("200", "300")
    again = call("review", file=FEED_A, id=saved["id"], text=text)
    assert not again["changed_on_disk"]
    done = save(call, {"file": FEED_A, "id": saved["id"], "token": again["token"]})
    assert done["problem"] is None and done["opened"]
    assert b"vacuum_hours: 300" in (example / FEED_A).read_bytes()


# A Linux folder reached from Windows, for example \\wsl.localhost\Ubuntu\home\me\empty.
WSL_FOLDER = os.environ.get("HF_TEST_WSL_FOLDER")


@pytest.mark.skipif(not WSL_FOLDER, reason="HF_TEST_WSL_FOLDER names no folder")
def test_a_folder_in_wsl(example: Path) -> None:
    folder = Path(str(WSL_FOLDER)) / "project"
    shutil.copytree(example, folder)
    place = project_module.wsl_place(folder)
    assert place is not None

    def linux(*command: str) -> str:
        return subprocess.run(
            ["wsl.exe", "--distribution", place[0], "--exec", *command],
            capture_output=True, text=True, check=True,
        ).stdout.strip()  # fmt: skip

    feed = f"{place[1]}/{FEED_A}"
    linux("chmod", "640", feed)
    project = Project(folder)
    old = project.read(FEED_A)
    assert old is not None
    assert project.save(FEED_A, old + b"# x\n", digest(old)).note is None
    assert linux("stat", "--format=%a", feed) == "640"
    assert project.read(FEED_A) == old + b"# x\n"
    assert engine.validate(project.root).to_dict()["ok"]

    linux("ln", "-s", "scenario_parallel", f"{place[1]}/feed_configuration/linked")
    linux("ln", "-s", "/etc/hostname", f"{place[1]}/feed_configuration/file.yml")
    report = engine.validate(project.root).to_dict()
    assert report["skipped_links"] == ["feed_configuration/file.yml", "feed_configuration/linked"]
    assert not report["ok"] and not report["complete"]
