"""The app reports what handu-flow itself reports."""

from __future__ import annotations

import importlib.util
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from conftest import FEED_A, REPOSITORY, link_folder

from handuflow_configurator import engine, guide

engine.load_library()
from handuflow.platform.storage.path import StoragePath  # noqa: E402
from handuflow.platform.storage.providers.local import LocalStorageProvider  # noqa: E402

FIXTURE = REPOSITORY / "tests" / "fixtures" / "handuflow_dir"

# (file, text to find, replacement) -> one broken project each.
BROKEN = {
    "valid": None,
    "vacuum too low": (FEED_A, "vacuum_hours: 168", "vacuum_hours: 1"),
    "vacuum is text": (FEED_A, "vacuum_hours: 168", 'vacuum_hours: "168"'),
    "unknown dependency": (FEED_A, '- "c"', '- "nobody"'),
    "own dependency": (FEED_A, '- "c"', '- "a"'),
    "duplicate identifier": (FEED_A, 'unique_identifier: "a"', 'unique_identifier: "b"'),
    "unknown load type": (FEED_A, '"FULL_LOAD"', '"FULL"'),
    "misspelled key": (FEED_A, "depends_on:", "depend_on:"),
    "duplicate key": (FEED_A, "feed_specs:", "target: {}\nfeed_specs:"),
    "not yaml": (FEED_A, "feed_meta:", "feed_meta: ["),
    "yaml list": (FEED_A, None, "- 1\n"),
    "empty feed": (FEED_A, None, ""),
    "not utf-8": (FEED_A, None, b"\xff\xfe\x00"),
    "no source name": (FEED_A, '  name: "employee"\n', ""),
    "backtick": (FEED_A, '"parallel_customers"', '"a`b"'),
    "bad target name": (FEED_A, '"parallel_customers"', '"a-b"'),
    "target of another feed": (FEED_A, '"parallel_customers"', '"parallel_orders"'),
    "no key": (FEED_A, 'primary_key: "id"', 'primary_key: ""'),
    "bad check": (FEED_A, '"null_check"', '"nil_check"'),
    "unknown parameter": (FEED_A, '- name: "null_check"', '- {name: "null_check", limit: 1}'),
    "no checks": (FEED_A, "data_quality_checks:", "data_quality_checks: []\nx:"),
    "no staging format": ("config.ini", "format=delta", "format="),
    "bad system name": ("config.ini", "system_name=HanduFLOW", "system_name=handu flow"),
    "missing environment": ("config.ini", "environment=local", ""),
    "log outside": ("config.ini", "log_directory_name=logs", "log_directory_name=../logs"),
    "bad log level": ("config.ini", "default_log_level=10", "default_log_level=high"),
    "bad lease": ("config.ini", "[LOGGING]", "[LOAD_LEASE]\nduration_seconds=5\n[LOGGING]"),
    "no section": ("config.ini", "[LOGGING]", ""),
    "not ini": ("config.ini", "[DEFAULT]", "DEFAULT"),
    "bad file name": ("feed_configuration/Bad-Name.yml", None, "a: 1\n"),
    "file named as the log folder": ("logs", None, "x"),
    "folder without feed": ("feed_configuration/empty/readme.txt", None, ""),
}

REAL_LIBRARY = """
import json, sys
import handuflow
assert "pyspark" in sys.modules
out = {}
for folder in sys.argv[1:]:
    try:
        configurator = handuflow.SystemConfigurator(folder, None)
        context = configurator.configure()
        context.logging.logger.handlers.clear()
        handuflow.ValidationRunner(context).run(raise_on_failure=True)
        out[folder] = []
    except handuflow.HanduflowError as error:
        many = error.context.get("failures")
        found = many or [{"code": error.code, "message": error.message}]
        out[folder] = [[item["code"], item["message"]] for item in found]
print(json.dumps(out))
"""


def _break(folder: Path, change: tuple[str, str | None, str | bytes] | None) -> None:
    if change is None:
        return
    name, old, new = change
    path = folder / name
    path.parent.mkdir(parents=True, exist_ok=True)
    if old is not None:
        text = path.read_text()
        assert old in text, f"{old!r} is not in {name}"
        new = text.replace(old, str(new), 1)
    path.write_bytes(new if isinstance(new, bytes) else new.encode())


def test_agrees_with_the_real_library(tmp_path: Path) -> None:
    """Every project gets the codes and messages of the library imported normally."""

    if importlib.util.find_spec("pyspark") is None:
        assert not os.environ.get("HF_TEST_NEEDS_PYSPARK"), "PySpark is not installed"
        pytest.skip("needs PySpark, to compare with the library imported normally")
    folders = {}
    own_runs = shutil.ignore_patterns("logs", "outbound")  # left by runs in these folders
    for number, (name, change) in enumerate(BROKEN.items()):
        folder = tmp_path / f"p{number}"
        shutil.copytree(REPOSITORY / "examples" / "handuflow_dir", folder, ignore=own_runs)
        _break(folder, change)
        folders[name] = folder
    folders["fixture"] = Path(shutil.copytree(FIXTURE, tmp_path / "fixture", ignore=own_runs))

    # Another process: here the library must stay without PySpark. Imports only, no Spark.
    result = subprocess.run(
        [sys.executable, "-c", REAL_LIBRARY, *map(str, folders.values())],
        env={**os.environ, "PYTHONPATH": str(REPOSITORY / "src")},
        capture_output=True,
        text=True,
        check=True,
    )
    real = json.loads(result.stdout.splitlines()[-1])

    seen = set()
    for name, folder in folders.items():
        report = engine.validate(folder)
        # The app also lists what a rule finds in further files, after the rule's first.
        firsts: dict[str, tuple[str, str]] = {}
        for problem in report.problems:
            firsts.setdefault(problem.rule, (problem.code, problem.message))
        expected = [
            (code, message.replace(f"{folder}/", "")) for code, message in real[str(folder)]
        ]
        assert list(firsts.values()) == expected, name
        if name != "fixture":  # its feeds share a target on purpose
            assert bool(expected) == (name != "valid"), name
        seen.update(code for code, _ in expected)
    assert len(seen) >= 22, sorted(seen)
    # Validating a project writes nothing into it, not even a log folder.
    assert not [path for path in tmp_path.glob("*/logs") if path.is_dir()]


def test_library_is_the_checkout_and_pyspark_is_never_loaded() -> None:
    library = engine.load_library()
    assert Path(library.location).resolve() == REPOSITORY / "src" / "handuflow"
    assert "pyspark" not in sys.modules
    assert "delta" not in sys.modules


def test_works_when_pyspark_cannot_be_imported(example: Path) -> None:
    code = (
        "import sys, pathlib\n"
        "class Block:\n"
        "    def find_spec(self, name, path=None, target=None):\n"
        "        if name.split('.')[0] in ('pyspark', 'delta', 'py4j'):\n"
        "            raise ModuleNotFoundError(name)\n"
        "sys.meta_path.insert(0, Block())\n"
        "from handuflow_configurator import engine\n"
        "report = engine.validate(pathlib.Path(sys.argv[1]))\n"
        "assert not report.problems, report.problems\n"
        "assert len(report.feeds) == 3\n"
    )
    environment = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join([str(REPOSITORY / "src"), str(REPOSITORY / "configurator")]),
    }
    subprocess.run([sys.executable, "-c", code, str(example)], env=environment, check=True)


def test_problems_name_their_file_and_every_bad_feed_is_listed(example: Path) -> None:
    folder = example / "feed_configuration" / "scenario_parallel"
    for name in ("a.yml", "c.yml"):
        path = folder / name
        path.write_text(path.read_text().replace("vacuum_hours: 168", "vacuum_hours: 1"))
    problems = engine.validate(example).problems
    assert [(p.code, p.file) for p in problems] == [
        ("HF-VALIDATION-028", FEED_A),
        ("HF-VALIDATION-028", FEED_A.replace("a.yml", "c.yml")),
    ]


def test_a_draft_is_checked_without_being_written(example: Path) -> None:
    draft = {"feed_configuration/new_area/d.yml": b"feed_meta: {}\n"}
    report = engine.validate(example, draft)
    assert "feed_configuration/new_area/d.yml" in report.feeds
    assert {p.file for p in report.problems} == {"feed_configuration/new_area/d.yml"}
    assert not (example / "feed_configuration" / "new_area").exists()


def test_old_logs_are_not_purged(example: Path) -> None:
    """A real run removes log folders older than log_retention_days; the app must not."""

    old = example / "logs" / "2001" / "01" / "01" / "hf_log_x.log"
    old.parent.mkdir(parents=True)
    old.write_text("keep me")
    assert engine.validate(example).problems == []
    assert old.read_text() == "keep me"


def test_links_out_of_the_folder_are_skipped_and_reported(example: Path, tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.yml").write_text("a: 1\n")
    link_folder(example / "feed_configuration" / "linked", outside)
    report = engine.validate(example)
    assert report.skipped_links == ["feed_configuration/linked"]
    # handu-flow follows the link, so the app must not call the project valid.
    assert not report.problems
    assert not report.to_dict()["ok"] and not report.to_dict()["complete"]
    assert not any("linked" in name for name in report.feeds)


def test_the_form_covers_every_key_the_library_knows() -> None:
    """A key added to handu-flow must get a field here (or a reason not to)."""

    known = engine.load_library().known_keys
    fields: set[tuple[str, ...]] = set()

    def collect(specs: list[dict]) -> None:
        for spec in specs:
            fields.add(tuple(spec["path"]))
            collect(spec.get("fields", []))

    for step in [*guide.FEED_STEPS, *guide.CONFIG_STEPS]:
        collect(step["fields"])
    tops = {path[0] for path in fields}
    assert known[""] <= tops
    for section, keys in known.items():
        if section:
            prefix = tuple(section.split("."))
            present = {
                path[len(prefix)]
                for path in fields
                if path[: len(prefix)] == prefix and len(path) > len(prefix)
            }
            assert keys - {"enabled"} <= present | {"type"}, section


def test_a_file_named_as_the_log_folder_is_a_problem(example: Path) -> None:
    (example / "logs").write_text("x")
    report = engine.validate(example)
    assert [p.code for p in report.problems] == ["HF-CONFIGURATION-003"]
    assert not report.to_dict()["ok"]


def test_a_link_the_system_cannot_follow_is_reported(tmp_path: Path) -> None:
    """As Windows shows a Linux link: a plain file with a reparse tag that does not exist."""

    def entry(tag: int, path: Path) -> Any:
        return SimpleNamespace(
            path=str(path), is_symlink=lambda: False, is_junction=lambda: False,
            stat=lambda follow_symlinks: SimpleNamespace(st_reparse_tag=tag),
        )  # fmt: skip

    assert engine.closed_link(entry(0xA000001D, tmp_path / "missing"))
    assert not engine.closed_link(entry(0x9000001A, tmp_path))  # a cloud file, readable
    assert not engine.closed_link(entry(0, tmp_path / "missing"))


def test_a_feed_folder_linked_twice_has_the_name_handu_flow_gives_it(example: Path) -> None:
    feeds = example / "feed_configuration"
    link_folder(feeds / "zz_link", feeds / "scenario_parallel")
    link_folder(feeds / "aa_link", feeds / "scenario_parallel")
    real = LocalStorageProvider().read_all_files_by_extension_recursively(
        StoragePath(feeds.as_posix()), "yml"
    )
    expected = sorted(Path(path.uri).relative_to(example).as_posix() for path in real)
    assert sorted(engine.validate(example).feeds) == expected
    assert expected[0] == "feed_configuration/aa_link/a.yml"


def test_every_feed_with_an_unknown_dependency_is_listed(example: Path) -> None:
    names = []
    for letter in "ac":
        path = example / FEED_A.replace("a.yml", f"{letter}.yml")
        data = yaml.safe_load(path.read_text())
        data["feed_meta"]["depends_on"] = ["nobody"]
        path.write_text(yaml.safe_dump(data, sort_keys=False))
        names.append(path.relative_to(example).as_posix())
    problems = engine.validate(example).problems
    assert sorted((p.code, p.file) for p in problems) == [("HF-VALIDATION-101", n) for n in names]


def test_the_lease_words_are_those_of_the_library(example: Path) -> None:
    spec = next(
        field for step in guide.CONFIG_STEPS for field in step["fields"]
        if field["path"] == ["LOAD_LEASE", "enabled"]
    )  # fmt: skip
    config = example / "config.ini"
    text = config.read_text()
    for word in spec["same"]:
        config.write_text(f"{text}\n[LOAD_LEASE]\nenabled = {word}\n")
        assert not engine.validate(example).problems, word
    assert spec["same"]["yes"] == spec["same"]["on"] == spec["same"]["1"] == "true"
