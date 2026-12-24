"""Only what changed is written; everything else stays byte for byte."""

from __future__ import annotations

import copy
import datetime
import functools
import random
import re
from collections import Counter
from pathlib import Path
from typing import Any

import pytest
import yaml
from conftest import REPOSITORY

from handuflow_configurator import engine, ini_edit, templates, yaml_edit
from handuflow_configurator.app import _merge, _to_page

load = engine.load_library().load_feed_yaml

FEED = """\
# Owner: sales team
feed_meta:
  unique_identifier: orders   # do not rename
  vacuum_hours: 168

  # Loads after these:
  depends_on:
    - customers  # first
    # the slow one
    - 'products'
source:
  catalog:   # default
  namespace: ["raw"]  # flow
  name: "orders"
  format: delta
x_custom: {keep: "me", n: 0x1F}   # unknown key
feed_specs:
    primary_key: order_id
    optimize_command: { enabled: true, where: { day: 2026-01-01 } }

    enforce_schema:
        type: struct
        fields:
        - {name: a, type: long, nullable: false, metadata: {}}
        # second
        - name: b
          type: string
          nullable: true
          metadata: {}
# checks
data_quality_checks:
- check_group_identifier: g1
  description: >-
    folded
    text
  column: a
  checks:
  - name: null_check
  - name: custom_check
    sql_query_full_dataset: |
      select *
      from t   -- all
    sql_query_fail_dataset: "select 1"
# the end
"""


def change(text: str, *edits: tuple[Any, ...]) -> str:
    """Apply (path..., value) edits; ``del`` removes."""

    new = copy.deepcopy(load(text))
    for *path, value in edits:
        at = new
        for key in path[:-1]:
            at = at[key]
        if value is DELETE:
            del at[path[-1]]
        elif isinstance(at, list) and path[-1] == len(at):
            at.append(value)
        else:
            at[path[-1]] = value
    result = yaml_edit.edit(text, new, load)
    assert yaml_edit.same(load(result), new)
    return result


DELETE = object()


def test_no_change_returns_the_same_text() -> None:
    assert change(FEED) is FEED


@pytest.mark.parametrize(
    ("edits", "old", "new"),
    [
        ([("feed_meta", "vacuum_hours", 200)], "hours: 168", "hours: 200"),
        (
            [("feed_meta", "unique_identifier", "sales")],
            "identifier: orders   #",
            "identifier: sales   #",
        ),
        ([("source", "catalog", "main")], "catalog:   #", 'catalog: "main"   #'),
        ([("source", "catalog", DELETE)], "  catalog:   # default\n", ""),
        ([("source", "namespace", ["raw", "eu"])], '["raw"]  # flow', '["raw", "eu"]  # flow'),
        ([("source", "name", "a: b #c")], '"orders"', '"a: b #c"'),
        ([("source", "format", "no")], "format: delta", 'format: "no"'),
        ([("source", "extra", "x")], "format: delta\n", 'format: delta\n  extra: "x"\n'),
        ([("feed_meta", "depends_on", 0, "clients")], "- customers  #", "- clients  #"),
        ([("feed_meta", "depends_on", 1, "it's")], "'products'", "'it''s'"),
        ([("feed_meta", "depends_on", 0, DELETE)], "    - customers  # first\n", ""),
        ([("feed_meta", "depends_on", 2, "z")], "'products'\n", "'products'\n    - \"z\"\n"),
        (
            [("feed_specs", "partition_columns", ["day"])],
            "          metadata: {}\n",
            '          metadata: {}\n    partition_columns:\n      - "day"\n',
        ),
        (
            [("feed_specs", "enforce_schema", "fields", 1, "nullable", False)],
            "nullable: true",
            "nullable: false",
        ),
        ([("data_quality_checks", 0, "column", "b")], "column: a", "column: b"),
        (
            [("data_quality_checks", 0, "check_group_identifier", DELETE)],
            "- check_group_identifier: g1\n  description",
            "- description",
        ),
        (
            [("data_quality_checks", 0, "checks", 0, "threshold", 0.1)],
            "  - name: null_check\n",
            "  - name: null_check\n    threshold: 0.1\n",
        ),
        (
            [("data_quality_checks", 0, "checks", 1, "sql_query_fail_dataset", "select 1\nfrom t")],
            '"select 1"\n',
            "|-\n      select 1\n      from t\n",
        ),
        (
            [("data_quality_checks", 0, "checks", 1, "sql_query_full_dataset", "select 2")],
            "|\n      select *\n      from t   -- all\n",
            '"select 2"\n',
        ),
    ],
)
def test_one_change_touches_nothing_else(edits: list, old: str, new: str) -> None:
    for eol in ("\n", "\r\n"):
        text = FEED.replace("\n", eol)
        assert FEED.count(old) == 1
        assert change(text, *edits) == text.replace(old.replace("\n", eol), new.replace("\n", eol))


def test_block_becomes_empty_and_back() -> None:
    empty = change(FEED, ("feed_meta", "depends_on", []))
    assert "  depends_on: []\n" in empty
    assert "# Loads after these:" in empty
    assert '      - "a"' in change("k:\n    a: 1\n    b:\n", ("k", "b", [{"x": 1}, "a"]))


def test_dates_and_odd_numbers_survive_the_page() -> None:
    old = load(FEED)
    page = _to_page(old)
    page["feed_meta"]["vacuum_hours"] = {"$": "number", "text": "720"}
    new = _merge(old, page)
    assert new["feed_specs"]["optimize_command"]["where"]["day"] == datetime.date(2026, 1, 1)
    assert yaml_edit.edit(FEED, new, load) == FEED.replace("168", "720")
    assert _merge(1, {"$": "number", "text": "1.0"}) == 1.0
    assert isinstance(_merge(1, {"$": "number", "text": "1.0"}), float)
    assert _merge(1, {"$": "number", "text": "many"}) == "many"


@pytest.mark.parametrize(
    "value",
    ["", " x ", "yes", "null", "2026-01-01", "1_000", "0x1", "12:30", "~", "a\tb", "é\u202e<b>",
     "\u2028", "x" * 3000, "a\n\nb\n", " a\nb", "a\n b  \nc", "a\r\nb", "%", "- a", "? a",
     "\\", '"', "'", "{{x}}", "&a", "*a", "!t", 0, -1, 1.5, 1e-7, 1e30, True, None, [], {}],
)  # fmt: skip
def test_every_value_is_read_back_as_it_was_given(value: Any) -> None:
    text = FEED
    for path in (
        ("source", "name"),
        ("source", "catalog"),
        ("feed_meta", "depends_on", 0),
        ("data_quality_checks", 0, "description"),
        ("source", "added"),
    ):
        text = change(text, (*path, value))
    assert text.count("#") >= FEED.count("#")


@pytest.mark.parametrize("text", ["a: &x [1]\nb: *x\n", "a: !!str 1\n"])
def test_files_the_form_cannot_edit_are_refused(text: str) -> None:
    assert yaml_edit.form_blocker(text)
    with pytest.raises(yaml_edit.EditError):
        yaml_edit.edit(text, {"a": 2}, load)


def _files() -> list[Path]:
    return [
        path
        for folder in ("examples/handuflow_dir", "tests/fixtures/handuflow_dir")
        for path in sorted((REPOSITORY / folder).rglob("*.yml"))
    ]


def comments(text: str) -> list[str]:
    """Every comment; no value in the files used here has `` #``."""

    return sorted(match[0].strip() for match in re.finditer(r"(?m)(?:^|\s)#.*$", text))


def places(value: Any, path: tuple = ()) -> list[tuple]:
    items = value.items() if isinstance(value, dict) else enumerate(value)
    found = []
    for key, item in items:
        found.append((*path, key))
        if isinstance(item, dict | list):
            found += places(item, (*path, key))
    return found


def at(value: Any, path: tuple) -> Any:
    for key in path:
        value = value[key]
    return value


def with_comments(text: str) -> str:
    """``text`` with a comment above and behind every line where one can stand."""

    values = load(text)
    lines = text.splitlines()
    for index in reversed(range(len(lines))):
        line = lines[index]
        indent = line[: len(line) - len(line.lstrip())]
        for new in ([f"{line}  # behind {index}"], [f"{indent}# above {index}", lines[index]]):
            trial = [*lines[:index], *new, *lines[index + 1 :]]
            try:
                if yaml_edit.same(load("\n".join(trial) + "\n"), values):
                    lines = trial
            except yaml.YAMLError:
                pass
    return "\n".join(lines) + "\n"


@functools.cache
def texts() -> tuple[str, ...]:
    files = [with_comments(path.read_text(encoding="utf-8")) for path in _files()]
    assert all(len(comments(text)) > 20 for text in files)
    return (*files, FEED, with_comments(FEED))


def test_random_changes_keep_every_comment() -> None:
    """Values are set and added, none removed: no comment may go. Or the edit is refused."""

    chance = random.Random(7)
    values = ["x", "a b", 5, 0.5, True, None, ["p", "q"], {"k": "v"}, "l1\nl2"]
    refused = done = 0
    for text in texts():
        for _ in range(12):
            new = copy.deepcopy(load(text))
            for _ in range(chance.randint(1, 4)):
                *path, key = chance.choice(places(new))
                parent = at(new, tuple(path))
                if chance.random() < 0.7:
                    parent[key] = copy.deepcopy(chance.choice(values))
                elif isinstance(parent, dict):
                    parent["added"] = copy.deepcopy(chance.choice(values))
                else:
                    parent.insert(key, copy.deepcopy(chance.choice(values)))
            try:
                result = yaml_edit.edit(text, new, load)
            except yaml_edit.EditError:
                refused += 1
                continue
            done += 1
            assert yaml_edit.same(load(result), new)
            assert comments(result) == comments(text)
    assert done > 50 and refused < done, (refused, done)


def test_removing_an_entry_removes_only_its_own_comments() -> None:
    chance = random.Random(7)
    refused = done = 0
    for text in texts():
        found = places(load(text))
        for *path, key in chance.sample(found, min(12, len(found))):
            new = copy.deepcopy(load(text))
            parent = at(new, tuple(path))
            if len(parent) == 1 and not path:
                continue
            del parent[key]
            node = yaml.compose(text)
            # Without its last entry a list is written as [], so all in it is removed.
            for step in (*path, key) if parent else path:
                if isinstance(node, yaml.MappingNode):
                    pair = next(p for p in node.value if load(f"k: {p[0].value}")["k"] == step)
                    start, node = pair[0].start_mark.index, pair[1]
                else:
                    node = node.value[step]
                    start = node.start_mark.index
            try:
                result = yaml_edit.edit(text, new, load)
            except yaml_edit.EditError:
                refused += 1
                continue
            done += 1
            own = text[start : text.find("\n", node.end_mark.index - 1) + 1]
            outside = text[:start] + "\n" + text[start + len(own) :]
            missing = Counter(comments(outside)) - Counter(comments(result))
            assert not missing, (path, key, missing)
    assert done > 50 and refused < done // 4, (refused, done)


@pytest.mark.parametrize(
    ("text", "new", "result"),
    [
        # A flow list or mapping over several lines, with comments inside.
        ("a: [\n  x,  # one\n  y\n]\nb: 1\n", {"a": ["x", "z"], "b": 1}, None),
        ("a: {\n  # one\n  x: 1\n}\nb: 1\n", {"a": {"x": 2}, "b": 1}, None),
        ("a: [x, y]  # one\nb: 1\n", {"a": ["z"], "b": 1}, 'a: ["z"]  # one\nb: 1\n'),
        # Every key of a mapping is another one.
        ("a:\n  x: 1  # one\n  y: 2\n", {"a": {"z": 1}}, None),
        ("a:  # keep\n  x: 1\n", {"a": {"z": 1}}, "a:  # keep\n  z: 1\n"),
        # A comment beside the mark of a block text.
        ("a: |  # one\n  x # no comment\n  y\nb: 1\n", {"a": "z", "b": 1}, 'a: "z"  # one\nb: 1\n'),
        ("a: >- # one\n  x\n", {"a": "l1\nl2"}, "a: |- # one\n  l1\n  l2\n"),
        # A comment between the removed first key and the next one.
        ("- x: 1\n  # two\n  y: 2\n", None, None),
        # What is emptied takes the comments of its entries along, not the one of its key.
        ("a:  # keep\n  - x  # one\n", {"a": []}, "a: []  # keep\n"),
    ],
)
def test_comments_stay_or_the_edit_is_refused(text: str, new: Any, result: str | None) -> None:
    if new is None:
        text, new = f"k:\n{text}", {"k": [{"y": 2}]}
    if result is None:
        with pytest.raises(yaml_edit.EditError, match="comment"):
            yaml_edit.edit(text, new, load)
    else:
        assert yaml_edit.edit(text, new, load) == result


INI = """\
; top
[DEFAULT]
system_name=Handu
Environment : local
[LOGGING]
# level
log_format=[%(asctime)s] a=b
  more
level = 1

; end of logging
[EMPTY]"""


def test_ini_changes_touch_nothing_else() -> None:
    for eol in ("\n", "\r\n"):
        text = INI.replace("\n", eol)
        values = ini_edit.read(text)
        assert ini_edit.edit(text, copy.deepcopy(values)) is text
        values["DEFAULT"]["environment"] = "prod"
        values["LOGGING"]["log_format"] = "%(message)s"
        values["LOGGING"]["added"] = "x"
        del values["LOGGING"]["level"]
        values["LOAD_LEASE"] = {"enabled": "true"}
        assert ini_edit.edit(text, values) == (
            INI.replace("local", "prod")
            .replace("[%(asctime)s] a=b\n  more", "%(message)s")
            .replace("level = 1\n", "added = x\n")
            .replace("[EMPTY]", "[EMPTY]\n\n[LOAD_LEASE]\nenabled = true")
            .replace("\n", eol)
        )


@pytest.mark.parametrize("value", ["a\nb", " a", "a\n[X]\ny=1"])
def test_ini_values_that_would_change_meaning_are_refused(value: str) -> None:
    values = ini_edit.read(INI)
    values["DEFAULT"]["environment"] = value
    with pytest.raises(yaml_edit.EditError):
        ini_edit.edit(INI, values)


def test_templates_are_valid_yaml_with_one_document() -> None:
    assert yaml.safe_load(templates.FEED_TEMPLATE.format(identifier="x"))["feed_meta"]
