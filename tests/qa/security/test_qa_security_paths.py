"""Paths from configuration: sql_file, log_directory_name, log_file_name (C61, C59).

Contract:
- docs/CONFIGURATION.md feed_specs custom_selection: "A relative path is relative to the
  project directory."
- docs/CONFIGURATION.md [LOGGING]: log_directory_name is the "Folder under the project
  directory for logs"; "Log files are written to
  <project>/<log_directory_name>/YYYY/MM/DD/<log_file_name>_<run_id>.log".
- SECURITY.md "Scope and practices": "Feed YAML, config.ini and custom SQL files are
  trusted input ... Protect these files like code." No containment of sql_file in the
  project directory is promised (QA review C61: not a defect, see verifier reasoning).

Every file outside the project is a synthetic file inside the test's tmp_path.
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path

from hf_qa_helpers import Project, World, assert_same_rows, feed_yaml, table_rows
from hf_qa_security_helpers import run_project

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


def test_absolute_sql_file_is_read_as_given_and_invalid_sql_fails_the_run(
    world: World, tmp_path: Path
) -> None:
    """Pins documented behaviour; QA review C61: not a defect, see verifier reasoning.

    CONFIGURATION.md custom_selection: "The SQL file's query replaces reading the source
    table" and only a *relative* path is made relative to the project directory, so an
    absolute path is used as given. SECURITY.md: custom SQL files are trusted input.
    The file here is outside the project and is not SQL. Oracle: the documented error
    codes, and no target table is created. (Echoing the SQL text in Spark's
    ParseException is not covered by any doc; truncating it is a P3 hardening item.)
    """
    world.create_source(SCHEMA, ROWS)
    outside = tmp_path / "outside" / "not_sql.txt"
    outside.parent.mkdir()
    outside.write_text("this is not a query\n", encoding="utf-8")
    project = _selection_project(world, tmp_path / "project", str(outside))

    outcome = run_project(project, world.spark)

    # API_REFERENCE.md: a load failure is raised as HF-DISPATCH-002 with the failing
    # feed's exception as __cause__; ERROR_CODES.md: HF-LOAD-004 is the failed query.
    error = outcome.error
    assert getattr(error, "code", None) == "HF-DISPATCH-002", outcome
    assert getattr(error.__cause__, "code", None) == "HF-LOAD-004", repr(error.__cause__)
    assert not world.spark.catalog.tableExists(world.tgt())


def test_relative_sql_file_is_resolved_against_the_project_directory(
    world: World, tmp_path: Path
) -> None:
    """Pins documented behaviour; QA review C61: not a defect, see verifier reasoning.

    CONFIGURATION.md: "A relative path is relative to the project directory."
    ``../outside.sql`` is therefore ``<project>/../outside.sql``; SECURITY.md declares the
    file trusted input. Oracle: the run completes and the target holds exactly that
    query's result (Python filter of the source rows).
    """
    world.create_source(SCHEMA, ROWS)
    (tmp_path / "outside.sql").write_text(
        f"SELECT * FROM {world.src()} WHERE id = 1", encoding="utf-8"
    )
    project = _selection_project(world, tmp_path / "project", "../outside.sql")

    outcome = run_project(project, world.spark)

    assert outcome.error is None and outcome.result.success, outcome
    assert outcome.result.stage == RunStage.COMPLETED
    assert_same_rows([{"id": 1, "name": "a"}], table_rows(world.spark, world.tgt()), ["id", "name"])


def test_symlinked_sql_file_inside_the_project_is_read_through_the_link(
    world: World, tmp_path: Path
) -> None:
    """Pins documented behaviour; QA review C61: not a defect, see verifier reasoning.

    The relative sql_file ``sql/sel.sql`` (relative to the project directory, per
    CONFIGURATION.md) is a symlink to a trusted file elsewhere. Oracle: the run completes
    and the target holds exactly that query's result (Python filter of the source rows).
    """
    world.create_source(SCHEMA, ROWS)
    outside = tmp_path / "outside_dir" / "real.sql"
    outside.parent.mkdir()
    outside.write_text(f"SELECT * FROM {world.src()} WHERE id = 2", encoding="utf-8")
    project = _selection_project(world, tmp_path / "project", "sql/sel.sql")
    project.write()
    (project.root / "sql").mkdir()
    os.symlink(outside, project.root / "sql" / "sel.sql")

    outcome = run_project(project, world.spark)

    assert outcome.error is None and outcome.result.success, outcome
    assert_same_rows([{"id": 2, "name": "b"}], table_rows(world.spark, world.tgt()), ["id", "name"])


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
