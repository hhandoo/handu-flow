"""Paths from configuration: sql_file, log_directory_name, log_file_name (C61, C59).

Contract:
- docs/CONFIGURATION.md feed_specs custom_selection: "A relative path is relative to the
  project directory."
- docs/CONFIGURATION.md [LOGGING]: log_directory_name is the "Folder under the project
  directory for logs"; "Log files are written to
  <project>/<log_directory_name>/YYYY/MM/DD/<log_file_name>_<run_id>.log".
- SECURITY.md: config files are trusted, but nothing says they grant read access to the
  driver's file system or that file contents end up in logs.

Every file outside the project is a synthetic file inside the test's tmp_path.
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path

from hf_qa_helpers import Project, World, assert_same_rows, feed_yaml, table_rows
from hf_qa_security_helpers import (
    FAKE_SECRET,
    all_text_under,
    exception_chain_text,
    run_project,
)

from handuflow.orchestrator.run_result import RunStage

SCHEMA = "id INT, name STRING"
ROWS = [(1, "a"), (2, "b")]


def _selection_project(world: World, root: Path, sql_file: str) -> Project:
    project = Project(root, staging_db=world.staging_db)
    project.add_feed(
        "f.yml",
        feed_yaml(
            "f1",
            "FULL_LOAD",
            (world.source_db, "src"),
            (world.target_db, "tgt"),
            custom_selection={"enabled": True, "sql_file": sql_file},
        ),
    )
    return project


def test_sql_file_contents_are_not_echoed_into_logs_or_errors(
    world: World, tmp_path: Path, capfd
) -> None:
    """QA-DEFECT C61. Invariant, not stated in docs: the contents of a file handu-flow
    reads as SQL are not copied into the log file, stdout or the raised error. The file
    here is outside the project (absolute path, accepted by the loader) and holds a
    secret-looking line, not SQL, as a credentials file would.

    Current code: spark.sql() raises a ParseException whose message embeds the whole text
    under "== SQL ==", and it is logged with its traceback (load_dispatcher, orchestrator).
    """
    world.create_source(SCHEMA, ROWS)
    outside = tmp_path / "outside" / "credentials.txt"
    outside.parent.mkdir()
    outside.write_text(f"aws_secret_access_key={FAKE_SECRET}\n", encoding="utf-8")
    project = _selection_project(world, tmp_path / "project", str(outside))

    outcome = run_project(project, world.spark)
    captured = capfd.readouterr()

    assert not (outcome.result is not None and outcome.result.success)
    logs = all_text_under(tmp_path / "project" / "logs")
    leaks = {
        "log file": FAKE_SECRET in logs,
        "stdout/stderr": FAKE_SECRET in captured.out + captured.err,
        "exception": FAKE_SECRET in exception_chain_text(outcome.error),
    }
    assert not any(leaks.values()), f"file contents leaked into: {leaks}"


def test_relative_sql_file_cannot_escape_the_project_directory(
    world: World, tmp_path: Path
) -> None:
    """QA-DEFECT C61. CONFIGURATION.md: "A relative path is relative to the project
    directory." ``../outside.sql`` resolves outside it.

    Expected (invariant, not stated in docs): such a path is rejected by validation and
    nothing is loaded. Current code reads the file and loads its query result.
    """
    world.create_source(SCHEMA, ROWS)
    (tmp_path / "outside.sql").write_text(f"SELECT * FROM {world.src()}", encoding="utf-8")
    project = _selection_project(world, tmp_path / "project", "../outside.sql")

    outcome = run_project(project, world.spark)

    assert outcome.error is None, repr(outcome.error)
    assert outcome.result.stage == RunStage.VALIDATION and not outcome.result.success, (
        f"a sql_file outside the project was accepted: {outcome.result}"
    )
    assert not world.spark.catalog.tableExists(world.tgt())


def test_symlinked_sql_file_inside_the_project_cannot_read_outside_it(
    world: World, tmp_path: Path
) -> None:
    """QA-DEFECT C61. Same invariant as the ``../`` case (not stated in docs): the
    relative sql_file ``sql/sel.sql`` is a symlink to a file outside the project.

    Expected: rejected by validation, nothing loaded. Current code follows the link.
    """
    world.create_source(SCHEMA, ROWS)
    outside = tmp_path / "outside_dir" / "real.sql"
    outside.parent.mkdir()
    outside.write_text(f"SELECT * FROM {world.src()}", encoding="utf-8")
    project = _selection_project(world, tmp_path / "project", "sql/sel.sql")
    project.write()
    (project.root / "sql").mkdir()
    os.symlink(outside, project.root / "sql" / "sel.sql")

    outcome = run_project(project, world.spark)

    assert outcome.error is None, repr(outcome.error)
    assert outcome.result.stage == RunStage.VALIDATION and not outcome.result.success, (
        f"a symlinked sql_file pointing outside the project was accepted: {outcome.result}"
    )
    assert not world.spark.catalog.tableExists(world.tgt())


def test_control_relative_sql_file_inside_the_project_loads(world: World, tmp_path: Path) -> None:
    """Control for C61. CONFIGURATION.md: a relative sql_file is relative to the project
    directory; ``sql/sel.sql`` loads exactly its query result (Python filter of the
    source rows).
    """
    world.create_source(SCHEMA, ROWS)
    project = _selection_project(world, tmp_path / "project", "sql/sel.sql")
    project.files["sql/sel.sql"] = f"SELECT * FROM {world.src()} WHERE id = 2"

    outcome = run_project(project, world.spark)

    assert outcome.error is None and outcome.result.success, outcome
    assert_same_rows([{"id": 2, "name": "b"}], table_rows(world.spark, world.tgt()), ["id", "name"])


def _logging_project(world: World, root: Path) -> Project:
    world.create_source(SCHEMA, ROWS)
    project = Project(root, staging_db=world.staging_db)
    project.add_feed(
        "f.yml",
        feed_yaml("f1", "FULL_LOAD", (world.source_db, "src"), (world.target_db, "tgt")),
    )
    return project


def test_log_directory_name_with_dotdot_does_not_write_outside_the_project(
    world: World, tmp_path: Path
) -> None:
    """Regression for QA defect NEW-security-1 (fixed). CONFIGURATION.md [LOGGING]: log_directory_name is the
    "Folder under the project directory for logs". ``../escaped_logs`` is not under it.

    Expected: nothing is created outside the project directory (the value is rejected,
    or the logs stay under the project). Current code joins the value to the project
    path unchecked and writes the run's log to ``<tmp>/escaped_logs/YYYY/MM/DD``.
    """
    project = _logging_project(world, tmp_path / "project")

    run_project(project, world.spark, {"LOGGING": {"log_directory_name": "../escaped_logs"}})

    escaped = tmp_path / "escaped_logs"
    written = (
        sorted(str(p.relative_to(tmp_path)) for p in escaped.rglob("*")) if escaped.exists() else []
    )
    assert written == [], f"files written outside the project: {written}"


def test_log_file_name_with_dotdot_stays_in_the_dated_log_folder(
    world: World, tmp_path: Path
) -> None:
    """Regression for QA defect NEW-security-2 (fixed). CONFIGURATION.md [LOGGING]: "Log files are written to
    <project>/<log_directory_name>/YYYY/MM/DD/<log_file_name>_<run_id>.log".
    log_file_name ``../../../../escaped`` must not place the file anywhere else.

    Expected: no log file outside ``<project>/logs/YYYY/MM/DD`` (rejected or contained).
    """
    project = _logging_project(world, tmp_path / "project")

    run_project(project, world.spark, {"LOGGING": {"log_file_name": "../../../../escaped"}})

    day = datetime.now().strftime("%Y/%m/%d")
    allowed = (tmp_path / "project" / "logs" / day).resolve()
    stray = [
        str(p.relative_to(tmp_path))
        for p in tmp_path.rglob("*.log")
        if p.resolve().parent != allowed
    ]
    assert stray == [], f"log files outside {allowed}: {stray}"
