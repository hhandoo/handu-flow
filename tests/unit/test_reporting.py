"""The load report: what it says, that its text stays text, and that it never harms a run."""

from __future__ import annotations

import base64
import configparser
import dataclasses
import hashlib
import json
import logging
import random
import re
import sys
import time
import tomllib
import uuid
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from handuflow import ConfigurationError
from handuflow.data_flow_manager.dataclass.feed_load_result import FeedLoadResult
from handuflow.data_flow_manager.dataclass.load_result import LoadResult
from handuflow.data_flow_manager.exceptions import LoadExecutionError
from handuflow.data_flow_manager.load_dispatcher import LoadDispatcher
from handuflow.data_flow_manager.load_manager import LoadManager
from handuflow.data_flow_manager.load_planner import LoadPlanner
from handuflow.data_flow_manager.load_strategy.base import LoadStrategy
from handuflow.data_quality.dataclass.result import CheckResult
from handuflow.orchestrator.run_result import RunResult, RunStage
from handuflow.platform.configurator import SystemConfigurator
from handuflow.platform.configurator.dataclasses.outbound import (
    OutboundConfiguration,
    parse_outbound_section,
)
from handuflow.platform.exceptions import DataFlowError, LoadErrors
from handuflow.platform.validation.validation_runner import ValidationRunner
from handuflow.reporting import RunRecorder, write_report
from handuflow.reporting.compatibility import COMPONENTS
from handuflow.reporting.feeds import MAX_TEXT, _waves
from handuflow.reporting.recorder import _seconds
from handuflow.reporting.writer import render_html

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "tests" / "ui"))

from report_samples import sample  # noqa: E402

HOSTILE = (
    "</script><script>alert(1)</script><img src=x onerror=alert(2)> {{data}} {{script}} & \u2028"
)


# ------------------------------------------------------------- [OUTBOUND]


def _outbound(text: str, reserved: tuple[str, ...] = ("feed_configuration", "logs")) -> Any:
    parser = configparser.ConfigParser(interpolation=None)
    parser.read_string("[DEFAULT]\nsystem_name = demo\nenvironment = dev\n[OUTBOUND]\n" + text)
    return parse_outbound_section(
        parser["OUTBOUND"], ignored_keys=parser.defaults().keys(), reserved_directories=reserved
    )


def test_without_a_section_reports_go_to_outbound() -> None:
    assert parse_outbound_section(None) == OutboundConfiguration(True, "outbound")
    assert _outbound("") == OutboundConfiguration(True, "outbound")


def test_an_older_project_that_logs_to_outbound_still_starts() -> None:
    found = parse_outbound_section(None, reserved_directories=("feed_configuration", "Outbound"))
    assert found.directory_name == "outbound_reports"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("enabled = off", OutboundConfiguration(False, "outbound")),
        ("ENABLED = Yes", OutboundConfiguration(True, "outbound")),
        ("directory_name = ./var/reports/", OutboundConfiguration(True, "var/reports")),
        ("directory_name = logs_of_loads", OutboundConfiguration(True, "logs_of_loads")),
    ],
)
def test_outbound_settings(text: str, expected: OutboundConfiguration) -> None:
    assert _outbound(text) == expected


@pytest.mark.parametrize(
    "text",
    [
        "enabled = maybe",
        "enabled =",
        "folder = x",
        "directory_name =",
        "directory_name = .",
        "directory_name = ../elsewhere",
        "directory_name = /tmp/reports",
        "directory_name = logs",
        "directory_name = LOGS/reports",
        "directory_name = feed_configuration/reports",
    ],
)
def test_unusable_outbound_settings_are_refused(text: str) -> None:
    with pytest.raises(ConfigurationError) as caught:
        _outbound(text)
    assert caught.value.code == "HF-CONFIGURATION-007"


def test_a_report_folder_around_the_log_folder_is_refused() -> None:
    with pytest.raises(ConfigurationError):
        _outbound("directory_name = var", reserved=("feed_configuration", "var/logs"))


# ---------------------------------------------------------- versions table


def test_the_version_table_equals_pyproject_and_readme() -> None:
    project = tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    required = {
        re.split(r"[><=]", text)[0].lower(): text
        for text in [*project["dependencies"], *project["optional-dependencies"]["spark"]]
    }
    parts = {part.key: part for part in COMPONENTS}
    assert project["requires-python"] == f">={parts['python'].minimum}"
    for key, package in (("spark", "pyspark"), ("delta", "delta-spark"), ("pyyaml", "pyyaml")):
        bounds = f">={parts[key].minimum},<{parts[key].below}"
        assert required[package].lower() == package + bounds

    rows = {
        cells[0]: cells
        for line in (REPO / "README.md").read_text(encoding="utf-8").splitlines()
        if line.startswith("|")
        for cells in [[cell.strip() for cell in line.strip("|").split("|")]]
        if len(cells) == 3
    }
    for key, title in (
        ("python", "Python"),
        ("spark", "Spark (PySpark)"),
        ("delta", "Delta Lake (delta-spark)"),
        ("java", "Java"),
        ("pyyaml", "PyYAML"),
    ):
        assert rows[title][1] == parts[key].tested, title
        assert rows[title][2].startswith(parts[key].accepted), title


@pytest.mark.parametrize(
    ("key", "installed", "status"),
    [
        ("spark", "4.3.0", "tested"),
        ("spark", "4.1.2", "accepted"),
        ("spark", "4.0.1", "outside"),
        ("spark", "5.0.0", "outside"),
        ("spark", None, "unknown"),
        ("python", "3.13.9", "tested"),
        ("python", "3.14.0", "accepted"),
        ("python", "3.12.3", "accepted"),
        ("python", "3.11.9", "outside"),
        ("delta", "4.2.0", "outside"),
        ("java", "17.0.12", "accepted"),
        ("java", "21.0.4", "tested"),
        ("java", "18", "outside"),
        ("pyyaml", "6.0.5", "tested"),
    ],
)
def test_version_status(key: str, installed: str | None, status: str) -> None:
    part = next(part for part in COMPONENTS if part.key == key)
    assert part.status(installed) == status


# ------------------------------------------------------------------ waves


def test_waves_are_those_of_the_load_planner() -> None:
    pick = random.Random(7)  # noqa: S311
    for _ in range(200):
        count = pick.randrange(1, 40)
        graph = {
            f"f{n:02d}": sorted({f"f{pick.randrange(n):02d}" for _ in range(pick.randrange(4))})
            if n
            else []
            for n in range(count)
        }
        manifests: Any = [
            SimpleNamespace(
                feed_meta=SimpleNamespace(unique_identifier=name, depends_on=tuple(parents))
            )
            for name, parents in pick.sample(sorted(graph.items()), count)
        ]
        planned = {
            manifest.feed_meta.unique_identifier: wave.index
            for wave in LoadPlanner().build_plan(manifests).waves
            for manifest in wave.manifests
        }
        assert _waves(graph) == planned


def test_a_cycle_or_an_unknown_parent_does_not_hang_the_report() -> None:
    assert _waves({"a": ["b"], "b": ["a"], "c": [], "d": ["gone"]}) == {
        "c": 0,
        "d": 0,
        "a": 1,
        "b": 1,
    }


# ------------------------------------------------------------ a real recorder


def _feed(name: str, source: str, *, depends_on: list[str] | None = None) -> dict[str, Any]:
    meta: dict[str, Any] = {"unique_identifier": name, "vacuum_hours": 168}
    if depends_on:
        meta["depends_on"] = depends_on
    check = {
        "check_group_identifier": "same_group",
        "description": "keys",
        "column": "id",
        "checks": [{"name": "null_check"}],
    }
    return {
        "feed_meta": meta,
        "load_details": {"type": "FULL_LOAD"},
        "source": {"catalog": None, "namespace": ["db"], "name": source, "format": "delta"},
        "target": {"catalog": None, "namespace": ["db"], "name": f"{name}_t", "format": "delta"},
        "feed_specs": {"primary_key": "id"},
        "data_quality_checks": [{**check, "run_type": t} for t in ("PRE_LOAD", "POST_LOAD")],
    }


Project = Callable[..., RunRecorder]


@pytest.fixture
def project(tmp_path: Path) -> Iterator[Project]:
    names: list[str] = []

    def make(feeds: dict[str, Any], outbound: str = "") -> RunRecorder:
        name = f"HFReport{uuid.uuid4().hex[:10]}"
        names.append(name)
        root = tmp_path / name
        (root / "feed_configuration").mkdir(parents=True)
        (root / "config.ini").write_text(
            f"[DEFAULT]\nsystem_name={name}\nenvironment=qa\n"
            "[STAGING_LAYER]\ncatalog=spark_catalog\nnamespace_comma_separated=staging\n"
            "table_prefix=t_\ntable_suffix=_s\nformat=delta\n"
            "[LOGGING]\ntype=standard\nlog_directory_name=logs\nlog_file_name=hf\n"
            f"default_log_level=10\n{outbound}",
            encoding="utf-8",
        )
        for file, document in feeds.items():
            text = document if isinstance(document, str) else yaml.safe_dump(document)
            (root / "feed_configuration" / file).write_text(text, encoding="utf-8")
        configurator = SystemConfigurator(str(root), object())  # type: ignore[arg-type]
        context = configurator.configure()
        assert context is not None
        return RunRecorder(context, "9.9.9")

    yield make
    for name in names:
        logger = logging.getLogger(name)
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()


def _loaded(name: str, *, error: Exception | None = None, mode: str = "INITIAL") -> FeedLoadResult:
    begin = datetime.now()
    result = LoadResult(
        success=error is None, load_type="FULL_LOAD", started_at=begin,
        completed_at=begin + timedelta(seconds=2), records_read=10, records_written=10,
        records_inserted=8, records_updated=2, records_deleted=1,
        source_version=3, target_version=4, load_mode=mode,
        error_message=str(error) if error else None,
    )  # fmt: skip
    return FeedLoadResult(name, 0, result, error)


def _checked(feed: str, *, passed: bool = True) -> CheckResult:
    return CheckResult(
        check_group_identifier="same_group", description="keys", run_type="PRE_LOAD",
        check_name="null_check", column="id", table_name="db.t", total_rows=10, passed_rows=10,
        failed_rows=0 if passed else 4, pass_pct=100.0, fail_pct=0.0 if passed else 40.0,
        threshold_pct=0.0, is_passed=passed, feed_identifier=feed,
    )  # fmt: skip


def _manager(*results: CheckResult, stopped_at: Any = None) -> Any:
    return SimpleNamespace(
        finished=dict(enumerate(results)),
        stopped_at=stopped_at,
        could_not_run=[],
        run_snapshot=None,
    )


def _dispatched(*results: FeedLoadResult, running: tuple[str, ...] = ()) -> Any:
    finished = {result.unique_identifier: result for result in results}
    return SimpleNamespace(finished=finished, started={*finished, *running})


def _done(recorder: RunRecorder) -> RunResult:
    return RunResult(recorder.context.run_id, True, RunStage.COMPLETED)


def _by_id(report: dict[str, Any]) -> dict[str, Any]:
    return {feed["id"]: feed for feed in report["feeds"]}


def _shape(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _shape(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_shape(value[0])] if value else []
    return None


def test_the_report_of_a_good_run(project: Project) -> None:
    recorder = project({"a.yml": _feed("a", "raw"), "b.yml": _feed("b", "a_t", depends_on=["a"])})
    for name in (
        "VALIDATION",
        "LOAD_LEASE",
        "RESTORE_HOLD",
        "PRE_LOAD_CHECKS",
        "LOAD",
        "POST_LOAD_CHECKS",
    ):
        with recorder.stage(name):
            pass
    recorder.managers["PRE_LOAD"] = _manager(_checked("b"), _checked("a"))
    recorder.record_loads(_dispatched(_loaded("a"), _loaded("b", mode="UNCHANGED")))

    report = recorder.build(_done(recorder), None)

    assert report["run"]["status"] == "succeeded"
    assert {stage["status"] for stage in report["stages"]} == {"completed"}
    feeds = _by_id(report)
    assert (feeds["a"]["status"], feeds["b"]["status"]) == ("loaded", "unchanged")
    assert (feeds["a"]["wave"], feeds["b"]["wave"]) == (0, 1)
    assert (feeds["a"]["data_from"], feeds["b"]["data_from"]) == (None, "a")
    load = feeds["a"]["load"]
    assert [load[f"rows_{k}"] for k in ("read", "written", "inserted", "updated", "deleted")] == [
        10, 10, 8, 2, 1,
    ]  # fmt: skip
    assert [c["status"] for c in feeds["a"]["checks"]] == ["passed", "not_run"]
    assert report["totals"]["checks_passed"] == 2
    assert report["totals"]["checks_not_run"] == 2
    assert report["totals"]["rows_written"] == 20


def test_a_failed_wave_keeps_the_results_of_the_feeds_that_loaded(project: Project) -> None:
    recorder = project(
        {
            "a.yml": _feed("a", "raw"),
            "b.yml": _feed("b", "raw2"),
            "c.yml": _feed("c", "b_t", depends_on=["b"]),
        }
    )
    bad = _loaded("b", error=RuntimeError("disk full"))
    error = LoadExecutionError(
        failed_results=[bad], completed_results=[_loaded("a"), bad], wave=0, feeds=["b"]
    )
    with recorder.stage("LOAD"):
        recorder.record_loads(_dispatched(_loaded("a"), bad))

    report = recorder.build(None, error)

    feeds = _by_id(report)
    assert {name: feed["status"] for name, feed in feeds.items()} == {
        "a": "loaded",
        "b": "failed",
        "c": "not_run",
    }
    assert feeds["b"]["load"]["error"] == "disk full"
    assert report["run"]["status"] == "failed"
    assert report["run"]["error_code"] == error.code
    assert report["totals"]["rows_written"] == 10, "a failed load is not counted as written"
    stages = {stage["name"]: stage["status"] for stage in report["stages"]}
    assert (stages["LOAD"], stages["POST_LOAD_CHECKS"]) == ("failed", "not_run")


def test_checks_of_feeds_with_the_same_group_name_are_not_mixed_up(project: Project) -> None:
    recorder = project({"a.yml": _feed("a", "raw"), "b.yml": _feed("b", "raw2")})
    recorder.managers["PRE_LOAD"] = _manager(_checked("b", passed=False), _checked("a"))
    feeds = _by_id(recorder.build(None, RuntimeError("x")))
    assert feeds["a"]["checks"][0]["status"] == "passed"
    assert feeds["b"]["checks"][0]["status"] == "failed"
    assert feeds["b"]["status_text"] == "Check failed, not loaded"


@pytest.mark.parametrize("check", ["null_check", None])
def test_a_check_that_could_not_run_is_marked(project: Project, check: str | None) -> None:
    recorder = project({"a.yml": _feed("a", "raw")})
    recorder.managers["PRE_LOAD"] = _manager(stopped_at=("a", "same_group", check))
    feed = recorder.build(None, RuntimeError("x"))["feeds"][0]
    assert [c["status"] for c in feed["checks"]] == ["error", "not_run"]
    assert feed["status"] == "failed"


def test_every_check_whose_source_moved_is_marked(project: Project) -> None:
    recorder = project({"a.yml": _feed("a", "raw"), "b.yml": _feed("b", "raw2")})
    manager = recorder.managers["PRE_LOAD"] = _manager()
    manager.could_not_run = [("a", "same_group", "null_check"), ("b", "same_group", "null_check")]
    feeds = _by_id(recorder.build(None, RuntimeError("moved")))
    assert [feeds[name]["checks"][0]["status"] for name in "ab"] == ["error", "error"]


def test_the_version_a_source_was_pinned_to_again_is_shown(project: Project) -> None:
    def pinned(version: int) -> Any:
        pin = SimpleNamespace(version=version, unpinned_reason=None)
        source = SimpleNamespace(kind="PINNED", upstream_feed=None)
        return SimpleNamespace(feed=lambda _: source, check_pin=lambda _: pin)

    recorder = project({"a.yml": _feed("a", "raw")})
    recorder.snapshot = pinned(5)
    manager = recorder.managers["PRE_LOAD"] = _manager()
    manager.run_snapshot = pinned(6)
    assert recorder.build(None, RuntimeError("x"))["feeds"][0]["pin"]["version"] == 6


def test_an_interrupted_load_keeps_what_was_loaded(project: Project) -> None:
    """Ctrl-C in the second wave: the dispatcher still knows the first one's results."""

    class Loads(LoadStrategy):
        def __init__(self, load_manifest: Any, configuration_context: Any) -> None:
            self.feed = load_manifest.feed_meta.unique_identifier

        def execute(self) -> LoadResult:
            if self.feed == "b":
                raise KeyboardInterrupt
            return _loaded(self.feed).result

    feeds = {name: _feed(name, "raw", depends_on=on) for name, on in (("a", []), ("b", ["a"]))}
    feeds["c"] = _feed("c", "raw", depends_on=["b"])
    recorder = project({f"{name}.yml": feed for name, feed in feeds.items()})
    manager = LoadManager(recorder.context)
    dispatcher = LoadDispatcher(recorder.context)
    dispatcher._strategies = {"FULL_LOAD": Loads}
    with pytest.raises(KeyboardInterrupt) as stop:
        dispatcher.dispatch_plan(LoadPlanner().build_plan(manager.build_manifests()))
    recorder.record_loads(dispatcher)

    report = recorder.build(None, stop.value)

    assert {name: feed["status_text"] for name, feed in _by_id(report).items()} == {
        "a": "Loaded",
        "b": "Interrupted, result unknown",
        "c": "Not loaded",
    }
    assert report["totals"]["rows_written"] == 10


@pytest.mark.parametrize("code", ["OPTIMIZE_FAILED", "VACUUM_FAILED", "PARTITIONING_FAILED"])
def test_failed_maintenance_says_that_the_data_is_there(project: Project, code: str) -> None:
    recorder = project({"a.yml": _feed("a", "raw")})
    error = DataFlowError(getattr(LoadErrors, code), feed="a")
    recorder.record_loads(_dispatched(_loaded("a", error=error)))
    feed = recorder.build(None, error)["feeds"][0]
    assert (feed["status"], feed["status_text"]) == ("failed", "Loaded, maintenance failed")
    assert feed["load"]["data_written"] is True


@pytest.mark.parametrize("committed", [False, True])
def test_a_lease_lost_after_the_commit(project: Project, committed: bool) -> None:
    recorder = project({"a.yml": _feed("a", "raw")})
    error = DataFlowError(LoadErrors.TARGET_LEASE_LOST, feed="a", data_committed=committed)
    recorder.record_loads(_dispatched(_loaded("a", error=error)))
    feed = recorder.build(None, error)["feeds"][0]
    assert feed["status_text"] == ("Loaded, lease lost" if committed else "Load failed")
    assert feed["load"]["data_written"] is committed


@pytest.mark.skipif(not hasattr(time, "tzset"), reason="the time zone cannot be set here")
def test_durations_when_the_clock_changes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TZ", "Europe/Berlin")
    time.tzset()
    try:
        begin = datetime(2026, 10, 25, 2, 50)
        assert _seconds(begin, datetime(2026, 10, 25, 2, 30, fold=1)) == 40 * 60
        assert _seconds(datetime(2026, 3, 29, 1, 59, 50), datetime(2026, 3, 29, 3, 0, 10)) == 20
    finally:
        monkeypatch.undo()
        time.tzset()


@pytest.mark.parametrize(
    ("path", "valid"),
    [
        (".gitignore", True),
        (".git/HEAD", True),
        ("outbound/2026-12-25/3f0c-9b1e/load_report.html", True),
        ("old/reports/2026-12-25/3f0c-9b1e/load_report.json", True),
        ("Load-Reports/2026-12-25/3f0c-9b1e/load_report.json", True),
        ("Load-Reports/Notes.txt", False),
        ("Load-Reports/2026-12-25/Extra/Deep/a.txt", False),
        ("old/2026-12-25/3f0c-9b1e/Notes.txt", False),
        ("README.md", False),
        ("feed_configuration/.hidden/a.yml", False),
        ("feed_configuration/2026-12-25/a.yml", False),
    ],
)
def test_names_in_the_project_folder(project: Project, path: str, valid: bool) -> None:
    """An earlier report folder must not stop the runs after directory_name was changed."""

    recorder = project({"a.yml": _feed("a", "raw")}, "[OUTBOUND]\ndirectory_name=reports\n")
    file = Path(recorder.context.storage_path.uri) / path
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text("x", encoding="utf-8")
    results = {r.validation_name: r for r in ValidationRunner(recorder.context).run()}
    result = results["enforce_HFdir_structure"]
    assert result.passed is valid
    assert (result.error_code is None) is valid


@pytest.mark.parametrize("spelling", ["{parent}//{name}", "{parent}/./{name}", "{parent}/{name}/"])
def test_an_earlier_report_folder_with_the_project_path_spelled_oddly(
    project: Project, spelling: str
) -> None:
    recorder = project({"a.yml": _feed("a", "raw")}, "[OUTBOUND]\ndirectory_name=reports\n")
    folder = Path(recorder.context.storage_path.uri)
    report = folder / "outbound/2026-12-25/3f0c-9b1e/load_report.json"
    report.parent.mkdir(parents=True)
    report.write_text("{}", encoding="utf-8")
    uri = spelling.format(parent=folder.parent, name=folder.name)
    context = dataclasses.replace(
        recorder.context, storage_path=dataclasses.replace(recorder.context.storage_path, uri=uri)
    )
    results = {r.validation_name: r for r in ValidationRunner(context).run()}
    assert results["enforce_HFdir_structure"].passed


def test_an_interrupted_run_says_so(project: Project) -> None:
    report = project({"a.yml": _feed("a", "raw")}).build(None, KeyboardInterrupt())
    assert report["run"]["status"] == "interrupted"
    assert report["run"]["reason"] == "KeyboardInterrupt"


def test_unreadable_feed_files_are_still_listed(project: Project) -> None:
    recorder = project(
        {
            "broken.yml": "feed_meta: [unclosed",
            "list.yml": "- 1\n- 2\n",
            "odd.yml": "feed_meta: 5\nsource: [x]\nfeed_specs: null\n"
            "data_quality_checks: [1, {checks: 3}, {checks: [4]}]\n",
            "long.yml": {"feed_meta": {"unique_identifier": "x" * 100_000}},
        }
    )
    report = recorder.build(None, RuntimeError("validation"))
    assert len(report["feeds"]) == 4
    assert "feed_configuration/broken.yml" in _by_id(report)
    assert max(len(feed["id"]) for feed in report["feeds"]) < MAX_TEXT + 100


def test_the_samples_of_the_browser_check_have_the_real_shape(project: Project) -> None:
    recorder = project({"a.yml": _feed("a", "raw")})
    recorder.record_loads(_dispatched(_loaded("a")))
    recorder.managers["PRE_LOAD"] = _manager(_checked("a"))
    real = recorder.build(_done(recorder), None)
    made_up = sample(1, "mixed")
    assert _shape(made_up["run"]) == _shape(real["run"])
    assert _shape(made_up["totals"]) == _shape(real["totals"])
    assert _shape(made_up["stages"]) == _shape(real["stages"])
    assert made_up["feeds"][0].keys() == real["feeds"][0].keys()
    assert made_up["feeds"][0]["load"].keys() == real["feeds"][0]["load"].keys()
    assert made_up["settings"].keys() == real["settings"].keys()
    assert made_up["system"].keys() == real["system"].keys()
    assert _shape(made_up["system"]["components"]) == _shape(real["system"]["components"])
    checks = [check for feed in sample(20, "mixed")["feeds"] for check in feed["checks"]]
    assert checks[0].keys() == real["feeds"][0]["checks"][0].keys()


# ---------------------------------------------------------------- the page


def _policy(page: str) -> str:
    found = re.search(r'http-equiv="Content-Security-Policy"\s+content="([^"]+)"', page)
    assert found
    return found.group(1)


def test_text_of_the_run_cannot_become_markup() -> None:
    report = sample(2, "mixed", fails=True)
    report["run"]["system_name"] = report["feeds"][0]["id"] = HOSTILE
    report["feeds"][0]["load"]["error"] = HOSTILE
    page = render_html(report)
    assert "<script>alert(1)" not in page
    assert "<img src=x" not in page
    # As a browser reads them: in any letter case, and with anything before the ">".
    blocks = re.findall(r"<script\b[^>]*>(.*?)</script\b[^>]*>", page, re.S | re.I)
    assert len(blocks) == 2, "the data and the page's own script"
    data = next(block for block in blocks if block.lstrip().startswith("{"))
    assert json.loads(data) == report


def test_the_page_allows_only_its_own_style_and_script() -> None:
    page = render_html(sample(3, "mixed"))
    policy = _policy(page)
    assert "default-src 'none'" in policy
    assert "unsafe" not in policy
    assert "http:" not in policy and "https:" not in policy
    for tag in ("style", "script"):
        texts = re.findall(rf"<{tag}(?![^>]*application/json)[^>]*>(.*?)</{tag}>", page, re.S)
        assert len(texts) == 1
        digest = base64.b64encode(hashlib.sha256(texts[0].encode()).digest()).decode()
        assert f"'sha256-{digest}'" in policy
    assert not re.findall(r'(?:src|href)="(?!data:|#)[^"]*"', page)


# ------------------------------------------------------------ writing files


def test_the_report_goes_to_date_and_run_id(project: Project) -> None:
    recorder = project({"a.yml": _feed("a", "raw")}, "[OUTBOUND]\ndirectory_name = out/runs\n")
    path = write_report(recorder, _done(recorder))
    assert path is not None
    root = Path(recorder.context.storage_path.uri)
    folder = root / "out" / "runs" / f"{recorder.started_at:%Y-%m-%d}" / recorder.context.run_id
    assert Path(path) == folder / "load_report.html"
    assert sorted(p.name for p in folder.iterdir()) == ["load_report.html", "load_report.json"]
    assert json.loads((folder / "load_report.json").read_text(encoding="utf-8"))["feeds"]


def test_no_report_when_it_is_off(project: Project) -> None:
    recorder = project({"a.yml": _feed("a", "raw")}, "[OUTBOUND]\nenabled = false\n")
    assert write_report(recorder, _done(recorder)) is None
    assert not (Path(recorder.context.storage_path.uri) / "outbound").exists()


def test_a_report_that_cannot_be_written_is_a_warning(project: Project) -> None:
    recorder = project({"a.yml": _feed("a", "raw")})
    root = Path(recorder.context.storage_path.uri)
    (root / "outbound").write_text("a file is in the way", encoding="utf-8")
    assert write_report(recorder, _done(recorder)) is None
    log = "".join(p.read_text(encoding="utf-8") for p in root.glob("logs/**/*.log"))
    assert "The load report could not be written" in log
    assert (root / "outbound").read_text(encoding="utf-8") == "a file is in the way"


def test_the_keys_are_those_the_load_uses(project: Project) -> None:
    composite = _feed("b", "raw")
    composite["feed_specs"]["composite_key"] = ["id", "line"]
    recorder = project({"a.yml": _feed("a", "raw"), "b.yml": composite})
    feeds = _by_id(recorder.build(None, None))
    assert (feeds["a"]["keys"], feeds["b"]["keys"]) == (["id"], ["id", "line"])


@pytest.mark.parametrize(("mode", "written"), [("INITIAL", True), ("UNCHANGED", False)])
def test_data_written_of_a_good_load(project: Project, mode: str, written: bool) -> None:
    recorder = project({"a.yml": _feed("a", "raw")})
    recorder.record_loads(_dispatched(_loaded("a", mode=mode)))
    feed = recorder.build(None, None)["feeds"][0]
    assert feed["load"]["data_written"] is written
    assert feed["status_text"] == ("Loaded" if written else "Nothing new")
