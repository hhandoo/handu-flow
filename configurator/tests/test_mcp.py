"""The MCP server: what an AI application can do to a project, and what it cannot."""

from __future__ import annotations

import io
import json
import os
import re
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from conftest import FEED_A

from handuflow_configurator import connect, engine, mcp
from handuflow_configurator.project import Project

META = {
    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
    "io.modelcontextprotocol/clientCapabilities": {},
}
SOURCE = Path(__file__).resolve().parents[1]


@pytest.fixture
def tools(example: Path) -> Callable[..., Any]:
    offered = mcp.Tools(Project(example))
    return lambda name, **arguments: offered.call(name, arguments)


def ask(server: mcp.Server, method: str, params: Any = None, **more: Any) -> Any:
    message = {"jsonrpc": "2.0", "id": 1, "method": method} | more
    if params is not None:
        message["params"] = params
    found = server.answer(json.dumps(message).encode())
    return None if found is None else json.loads(found)


@pytest.fixture
def server(example: Path) -> mcp.Server:
    return mcp.Server(mcp.Tools(Project(example)))


# Tools


def test_a_change_is_read_previewed_and_saved(tools: Any, example: Path) -> None:
    project = tools("get_project")
    assert project["valid"] and FEED_A in project["files"] and project["files"][0] == "config.ini"
    before = (example / FEED_A).read_bytes()
    read = tools("read_file", file=FEED_A)
    preview = tools(
        "preview_change", file=FEED_A, version=read["version"],
        replacements=[{"old": "vacuum_hours: 168", "new": "vacuum_hours: 200"}],
    )  # fmt: skip
    assert preview["valid"] and preview["problems"] == []
    changed = [line for line in preview["diff"].splitlines() if line[0] in "+-"]
    assert [line[0] for line in changed] == ["-", "+"] and "200" in changed[1]
    assert (example / FEED_A).read_bytes() == before, "a preview must write nothing"
    saved = tools("save_change", change_id=preview["change_id"])
    after = (example / FEED_A).read_bytes()
    assert after == before.replace(b"vacuum_hours: 168", b"vacuum_hours: 200")
    assert Path(saved["backup"]).read_bytes() == before
    assert saved["valid"] and saved["version"] == tools("read_file", file=FEED_A)["version"]
    with pytest.raises(mcp.ToolError, match="no such preview"):
        tools("save_change", change_id=preview["change_id"])


def test_a_change_with_problems_needs_a_second_word(tools: Any, example: Path) -> None:
    before = (example / FEED_A).read_bytes()
    version = tools("read_file", file=FEED_A)["version"]
    preview = tools(
        "preview_change", file=FEED_A, version=version,
        replacements=[{"old": "vacuum_hours: 168", "new": "vacuum_hours: 1"}],
    )  # fmt: skip
    assert [problem["code"] for problem in preview["problems"]] == ["HF-VALIDATION-028"]
    assert not preview["valid"]
    with pytest.raises(mcp.ToolError, match="nothing was saved"):
        tools("save_change", change_id=preview["change_id"])
    assert (example / FEED_A).read_bytes() == before
    saved = tools("save_change", change_id=preview["change_id"], save_with_problems=True)
    assert not saved["valid"] and (example / FEED_A).read_bytes() != before


def test_a_save_is_checked_against_the_project_as_it_is_now(tools: Any, example: Path) -> None:
    """Two new feeds, each fine alone, that write the same table."""

    text = tools("read_file", file=FEED_A)["text"]
    fresh = re.sub(r"parallel_customers\b", "brand_new", text.replace('"a"', '"brand_new"', 1))
    first = tools("preview_change", file="feed_configuration/n/x.yml", text=fresh)
    second = tools("preview_change", file="feed_configuration/n/y.yml", text=fresh)
    assert first["valid"] and second["valid"] and first["folder"] == str(example)
    assert tools("save_change", change_id=first["change_id"])["valid"]
    with pytest.raises(mcp.ToolError, match="changed since the preview"):
        tools("save_change", change_id=second["change_id"])
    assert not (example / "feed_configuration/n/y.yml").exists()
    assert not tools("save_change", change_id=second["change_id"], save_with_problems=True)["valid"]


def test_changes_of_others_are_never_overwritten(tools: Any, example: Path) -> None:
    path = example / FEED_A
    old = tools("read_file", file=FEED_A)
    change = {"file": FEED_A, "version": old["version"], "text": old["text"] + "# mine\n"}
    preview = tools("preview_change", **change)
    theirs = path.read_bytes() + b"# theirs\n"
    path.write_bytes(theirs)
    with pytest.raises(mcp.ToolError, match="changed by another program"):
        tools("save_change", change_id=preview["change_id"])
    with pytest.raises(mcp.ToolError, match="Read it again"):
        tools("preview_change", **change)
    with pytest.raises(mcp.ToolError, match="Read it first"):
        tools("preview_change", file=FEED_A, text="x")
    path.unlink()
    with pytest.raises(mcp.ToolError, match="does not exist any more"):
        tools("preview_change", **change)
    path.write_bytes(theirs)
    assert path.read_bytes() == theirs


def test_a_new_feed_is_created_once(tools: Any, example: Path) -> None:
    text = tools("read_file", file=FEED_A)["text"]
    file = "feed_configuration/added/orders.yml"
    first = tools("preview_change", file=file, text=text)
    second = tools("preview_change", file=file, text=text + "# other\n")
    assert first["new_file"] and not (example / file).exists()
    assert "HF-VALIDATION" in first["problems"][0]["code"], "the identifier is used twice"
    tools("save_change", change_id=first["change_id"], save_with_problems=True)
    assert (example / file).read_text() == text
    with pytest.raises(mcp.ToolError, match="changed by another program"):
        tools("save_change", change_id=second["change_id"], save_with_problems=True)
    assert (example / file).read_text() == text


@pytest.mark.parametrize(
    "file",
    ["../outside.yml", "feed_configuration/../../x.yml", "/etc/passwd", "README.md", ".env",
     "feed_configuration/x.sql", "C:\\x.yml", "feed_configuration/a:b.yml", ""],
)  # fmt: skip
def test_other_files_cannot_be_reached(tools: Any, file: str) -> None:
    with pytest.raises(mcp.ToolError):
        tools("read_file", file=file)
    with pytest.raises(mcp.ToolError):
        tools("preview_change", file=file, text="x: 1\n")


def test_line_ends_stay(tools: Any, example: Path) -> None:
    path = example / FEED_A
    path.write_bytes(path.read_bytes().replace(b"\n", b"\r\n"))
    before = path.read_bytes()
    read = tools("read_file", file=FEED_A)
    preview = tools(
        "preview_change", file=FEED_A, version=read["version"],
        replacements=[{"old": "vacuum_hours: 168\n", "new": "vacuum_hours: 169\n# why\n"}],
    )  # fmt: skip
    tools("save_change", change_id=preview["change_id"])
    want = before.replace(b"vacuum_hours: 168\r\n", b"vacuum_hours: 169\r\n# why\r\n")
    assert path.read_bytes() == want


@pytest.mark.parametrize(
    ("text", "old", "problem"),
    [("abc", "x", "does not occur"), ("abab", "ab", "more than once"),
     ("aaa", "aa", "more than once"), ("abc", "", "does not occur")],
)  # fmt: skip
def test_a_replacement_must_be_unique(text: str, old: str, problem: str) -> None:
    with pytest.raises(mcp.ToolError, match=problem):
        mcp._replace(text, [{"old": old, "new": "y"}])


def test_replacements_apply_in_order() -> None:
    changes = [{"old": "a", "new": "c"}, {"old": "cb", "new": "d"}]
    assert mcp._replace("ab", changes) == "d"


@pytest.mark.parametrize(
    ("name", "arguments", "problem"),
    [
        ("read_file", {}, "file is missing"),
        ("read_file", {"file": 1}, "must be of type string"),
        ("read_file", {"file": "config.ini", "more": 1}, "is not an argument"),
        ("read_file", [], "The arguments must be"),
        ("get_reference", {"about": "x"}, "must be one of"),
        ("preview_change", {"file": FEED_A}, "either replacements or text"),
        ("preview_change", {"file": FEED_A, "replacements": []}, "is empty"),
        ("preview_change", {"file": FEED_A, "replacements": [{"old": "x"}]}, "new is missing"),
        ("preview_change", {"file": "feed_configuration/n.yml", "text": "\ud800"}, "UTF-8"),
        ("save_change", {"change_id": "x"}, "no such preview"),
        ("save_change", {"change_id": "x", "save_with_problems": "yes"}, "type boolean"),
    ],
)
def test_wrong_arguments_are_explained(
    server: mcp.Server, name: str, arguments: Any, problem: str
) -> None:
    ask(server, "initialize", {"protocolVersion": "2025-11-25"})
    result = ask(server, "tools/call", {"name": name, "arguments": arguments})["result"]
    assert result["isError"] and problem in result["content"][0]["text"]


def test_nothing_changed_gives_no_change_id(tools: Any) -> None:
    read = tools("read_file", file="config.ini")
    same = tools("preview_change", file="config.ini", version=read["version"], text=read["text"])
    assert same == {"file": "config.ini", "changed": False}


def test_a_saved_file_is_never_reported_as_not_saved(
    tools: Any, example: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    read = tools("read_file", file=FEED_A)
    preview = tools(
        "preview_change", file=FEED_A, version=read["version"], text=read["text"] + "# x\n"
    )

    validate, answers = engine.validate, iter([True, False])

    def broken(*args: Any) -> engine.Report:
        if next(answers):  # the check before writing
            return validate(*args)
        raise OSError("the folder is gone")

    monkeypatch.setattr(engine, "validate", broken)
    saved = tools("save_change", change_id=preview["change_id"])
    assert saved["saved"] == FEED_A and "Saved, but" in saved["note"]
    assert (example / FEED_A).read_text().endswith("# x\n")


def test_only_the_newest_previews_are_kept(tools: Any) -> None:
    read = tools("read_file", file=FEED_A)
    previews = [
        tools("preview_change", file=FEED_A, version=read["version"], text=f"{read['text']}# {n}\n")
        for n in range(mcp.KEPT_PREVIEWS + 1)
    ]
    with pytest.raises(mcp.ToolError, match="no such preview"):
        tools("save_change", change_id=previews[0]["change_id"])
    tools("save_change", change_id=previews[-1]["change_id"])


def test_the_reference_names_every_key_the_library_knows(tools: Any) -> None:
    known = engine.load_library().known_keys
    shown = tools("get_reference", about="config")["known_keys"]
    shown |= tools("get_reference", about="feed")["known_keys"]
    assert {name or "top level": sorted(keys) for name, keys in known.items()} == shown


# Protocol


def test_the_current_protocol(server: mcp.Server) -> None:
    found = ask(server, "server/discover", {"_meta": META})["result"]
    assert found["supportedVersions"] == ["2026-07-28"] and found["resultType"] == "complete"
    listed = ask(server, "tools/list", {"_meta": META})["result"]
    assert {"resultType", "tools", "ttlMs", "cacheScope"} <= set(listed)
    called = ask(server, "tools/call", {"_meta": META, "name": "get_project"})["result"]
    assert called["resultType"] == "complete" and not called["isError"]
    assert json.loads(called["content"][0]["text"]) == called["structuredContent"]


@pytest.mark.parametrize("version", ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"])
def test_older_protocols(server: mcp.Server, version: str) -> None:
    opened = ask(server, "initialize", {"protocolVersion": version, "capabilities": {}})
    assert opened["result"]["protocolVersion"] == version
    assert opened["result"]["serverInfo"]["name"] == "handu-flow-configurator"
    assert server.answer(b'{"jsonrpc":"2.0","method":"notifications/initialized"}') is None
    assert ask(server, "ping")["result"] == {}
    assert set(ask(server, "tools/list")["result"]) == {"tools"}


def test_an_unknown_old_version_gets_ours(server: mcp.Server) -> None:
    opened = ask(server, "initialize", {"protocolVersion": "1999-01-01"})
    assert opened["result"]["protocolVersion"] == "2025-11-25"


@pytest.mark.parametrize(
    ("method", "params", "code"),
    [
        ("tools/list", {}, -32602),
        ("tools/list", {"_meta": {k: v for k, v in META.items() if "client" not in k}}, -32602),
        ("tools/list", {"_meta": META | {next(iter(META)): "2030-01-01"}}, -32022),
        ("resources/list", {"_meta": META}, -32601),
        ("tools/call", {"_meta": META, "name": "delete_everything"}, -32602),
        ("tools/call", {"_meta": META, "name": ["x"]}, -32602),
        ("tools/list", [], -32600),
    ],
)
def test_refusals(server: mcp.Server, method: str, params: Any, code: int) -> None:
    answer = ask(server, method, params)
    assert answer["error"]["code"] == code and answer["id"] == 1


@pytest.mark.parametrize(
    ("line", "code"),
    [(b"{", -32700), (b"\xff\xfe", -32700), (b"[" * 100_000, -32700), (b"1", -32600),
     (b"[]", -32600), (b'{"id":1,"method":"ping"}', -32600),
     (b'{"jsonrpc":"2.0","id":null,"method":"ping"}', -32600)],
)  # fmt: skip
def test_nonsense_is_answered_and_survived(server: mcp.Server, line: bytes, code: int) -> None:
    assert json.loads(server.answer(line) or "")["error"]["code"] == code
    assert "result" in ask(server, "initialize", {"protocolVersion": "2025-11-25"})


def test_a_batch(server: mcp.Server) -> None:
    ask(server, "initialize", {"protocolVersion": "2025-03-26"})
    note = {"jsonrpc": "2.0", "method": "notifications/cancelled"}
    batch = [{"jsonrpc": "2.0", "id": n, "method": "ping"} for n in (1, 2)] + [note]
    answers = json.loads(server.answer(json.dumps(batch).encode()) or "")
    assert [answer["id"] for answer in answers] == [1, 2]
    assert server.answer(json.dumps([note]).encode()) is None


def test_every_tool_is_described_and_answers(server: mcp.Server) -> None:
    for tool in mcp.TOOLS:
        assert callable(getattr(mcp.Tools, f"_{tool['name']}"))
        assert tool["annotations"]["readOnlyHint"] == (tool["name"] != "save_change")


def test_a_folder_without_a_project_is_refused(tmp_path: Path) -> None:
    for folder in (tmp_path, tmp_path / "missing"):
        log, out = io.StringIO(), io.BytesIO()
        assert mcp.serve(str(folder), io.BytesIO(), out, log) == 2
        assert log.getvalue().startswith("handu-flow: ") and out.getvalue() == b""


# As an AI application starts it


def test_the_command_in_the_window_starts_the_server(example: Path, tmp_path: Path) -> None:
    """The command and the JSON the user copies, run as they are, from another folder."""

    shown = connect.connection(example)
    entry = json.loads(shown["json"] or "")["mcpServers"][connect.server_name(example)]
    # PowerShell needs quotes around the equals sign and the path.
    quote = "'" if sys.platform == "win32" else ""
    assert (shown["command"] or "").startswith(f"claude mcp add --env {quote}PYTHONPATH=")
    end = "'--'" if sys.platform == "win32" else "--"
    named = f" --transport stdio {connect.server_name(example)} {end} "
    assert named in (shown["command"] or "")
    library = str(SOURCE.parent / "src")
    environment = os.environ | entry["env"]
    environment["PYTHONPATH"] += os.pathsep + library
    messages = [
        {"id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
        {"id": 2, "method": "tools/call", "params": {"name": "get_project"}},
    ]
    done = subprocess.run(
        [entry["command"], *entry["args"]],
        input="".join(json.dumps({"jsonrpc": "2.0"} | m) + "\n" for m in messages).encode(),
        capture_output=True, timeout=60, env=environment, cwd=tmp_path, check=True,
    )  # fmt: skip
    answers = [json.loads(line) for line in done.stdout.splitlines()]
    assert [answer["id"] for answer in answers] == [1, 2], done.stderr
    assert answers[1]["result"]["structuredContent"]["valid"]


def test_the_packaged_app_names_its_own_program(monkeypatch: pytest.MonkeyPatch) -> None:
    folder = Path("project folder")
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "executable", str(Path("apps") / "handu-flow-configurator"))
    monkeypatch.setattr(sys, "platform", "linux")
    shown = connect.connection(folder)
    program = str(Path("apps") / "handu-flow-configurator")
    entry = json.loads(shown["json"] or "")["mcpServers"][connect.server_name(folder)]
    assert entry == {"command": program, "args": ["--mcp", str(folder)]}
    assert (shown["command"] or "").endswith("--mcp 'project folder'")
    monkeypatch.setattr(sys, "platform", "win32")
    shown = connect.connection(folder)
    entry = json.loads(shown["json"] or "")["mcpServers"][connect.server_name(folder)]
    assert Path(entry["command"]).name == connect.CONSOLE_PROGRAM
    assert (shown["command"] or "").endswith("--mcp 'project folder'")
    assert " '--' " in (shown["command"] or "")
    assert shown["shell"] == "PowerShell"


@pytest.mark.parametrize(
    ("part", "quoted"),
    [("claude", "claude"), ("--mcp", "--mcp"), ("--", "'--'"), ("C:\\R&D\\x", "'C:\\R&D\\x'"),
     ("C:\\a (1)\\$x", "'C:\\a (1)\\$x'"), ("it's", "'it''s'"),
     ("a\u2019b", "'a\u2019\u2019b'"), ("a,b", "'a,b'")],
)  # fmt: skip
def test_nothing_in_a_path_means_something_to_powershell(part: str, quoted: str) -> None:
    assert connect.powershell([part]) == quoted


def test_each_project_has_a_server_name_of_its_own() -> None:
    dev, prod = Path("/dev/handuflow_dir"), Path("/prod/handuflow_dir")
    names = {connect.server_name(p) for p in (dev, prod, Path("/x/M\u00e4rz & Co"), Path("/"))}
    assert len(names) == 4
    for name in names:
        assert re.fullmatch(r"[A-Za-z0-9_-]{1,40}", name), name


def test_an_app_that_was_not_moved_yet_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "platform", "darwin")
    for place, warns in (
        ("/private/var/folders/x/AppTranslocation/1/d/x.app/Contents/MacOS/x", True),
        ("/Volumes/handu-flow-configurator/x.app/Contents/MacOS/x", True),
        ("/Applications/x.app/Contents/MacOS/x", False),
    ):
        monkeypatch.setattr(sys, "executable", place)
        note = connect._place_note(place)
        assert (note is not None) == warns
