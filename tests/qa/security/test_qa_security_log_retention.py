"""Standard log retention purge (C59).

Contract: docs/CONFIGURATION.md [LOGGING]: "log_retention_days ... Day folders older
than this are removed. 0 or less keeps everything." and "Log files are written to
<project>/<log_directory_name>/YYYY/MM/DD/<log_file_name>_<run_id>.log".
The purge runs when the logger is created (SystemConfigurator.configure()).

Invariant, not stated in docs: the purge only removes day folders of the project's own
log directory; it never deletes anything outside it (through a symlink, or through a
log_directory_name pointing outside the project), and a symlink in the log tree never
makes the run fail. Every tree here is built inside the test's tmp_path.
"""

from __future__ import annotations

import datetime as dt
import os
from pathlib import Path

from hf_qa_helpers import Project, World, feed_yaml, unique_tag
from hf_qa_security_helpers import configure_only, run_project, write_minimal_config


def _project(tmp_path: Path, world: World) -> tuple[Path, str]:
    name = f"HFQA{unique_tag()}"
    root = write_minimal_config(tmp_path / "project", system_name=name, staging_db=world.staging_db)
    return root, name


def _sentinel(path: Path, text: str = "keep") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def test_documented_purge_removes_expired_day_folders_only(world: World, tmp_path: Path) -> None:
    """QA-REFUTES C59 (documented part). "Day folders older than this are removed": the
    expired day folder logs/2020/01/01 is removed, whatever it holds (the docs say day
    folders, not log files). A folder that is not a YYYY/MM/DD day folder and a recent
    day folder are kept.
    """
    root, name = _project(tmp_path, world)
    expired = _sentinel(root / "logs" / "2020" / "01" / "01" / "other_app.txt")
    not_a_day = _sentinel(root / "logs" / "archive" / "keep.txt")
    odd_day = _sentinel(root / "logs" / "2020" / "01" / "1x" / "keep.txt")
    recent_dir = root / "logs" / dt.date.today().strftime("%Y/%m/%d")
    recent = _sentinel(recent_dir / "earlier_run.log")

    outcome = configure_only(root, world.spark, name)

    assert outcome.error is None, repr(outcome.error)
    assert not expired.parent.exists()
    assert not_a_day.exists() and odd_day.exists() and recent.exists()


def test_purge_does_not_follow_a_symlinked_year_folder_out_of_the_log_tree(
    world: World, tmp_path: Path
) -> None:
    """Regression for QA defect C59 (fixed). logs/2020 is a symlink to another tree (``archive/2020``) holding
    ``01/01/keep.txt``. The purge descends through the symlink (is_dir follows links)
    and rmtree's the real folder ``archive/2020/01/01`` outside the log directory.

    Expected: ``archive/2020/01/01/keep.txt`` survives; configure() succeeds.
    """
    root, name = _project(tmp_path, world)
    outside = _sentinel(tmp_path / "archive" / "2020" / "01" / "01" / "keep.txt")
    (root / "logs").mkdir(parents=True)
    os.symlink(tmp_path / "archive" / "2020", root / "logs" / "2020")

    outcome = configure_only(root, world.spark, name)

    assert outside.exists(), "a file outside the log directory was deleted by the purge"
    assert outcome.error is None, repr(outcome.error)


def test_symlinked_expired_day_folder_neither_breaks_the_run_nor_deletes_its_target(
    world: World, tmp_path: Path
) -> None:
    """Regression for QA defect C59 (fixed). logs/2020/01/02 is a symlink to another folder (holding
    keep.txt). The purge calls shutil.rmtree on it, which refuses symlinks with OSError.

    Expected: the other folder's file survives and configure() succeeds (the logger
    can be created, so every run can still start). Current code turns the OSError into
    ConfigurationError LOGGER_ERROR: every run of the project fails until the link is
    removed by hand.
    """
    root, name = _project(tmp_path, world)
    target = _sentinel(tmp_path / "elsewhere" / "keep.txt")
    (root / "logs" / "2020" / "01").mkdir(parents=True)
    os.symlink(tmp_path / "elsewhere", root / "logs" / "2020" / "01" / "02")

    outcome = configure_only(root, world.spark, name)

    assert target.exists()
    assert outcome.error is None, f"configure() failed: {outcome.error!r}"


def test_purge_does_not_delete_outside_the_project_before_validation(
    world: World, tmp_path: Path
) -> None:
    """Regression for QA defect C59 (fixed). CONFIGURATION.md: log_directory_name is the "Folder under the
    project directory for logs". With ``../shared_logs`` the purge runs (inside
    configure(), before validation) on ``<tmp>/shared_logs`` and deletes another
    application's expired day folder there.

    Expected: the file outside the project survives, whatever validation then decides.
    """
    world.create_source("id INT, name STRING", [(1, "a")])
    outside = _sentinel(tmp_path / "shared_logs" / "2020" / "01" / "01" / "other_team.log")
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed(
        "f.yml",
        feed_yaml("f1", "FULL_LOAD", (world.source_db, "src"), (world.target_db, "tgt")),
    )

    outcome = run_project(
        project, world.spark, {"LOGGING": {"log_directory_name": "../shared_logs"}}
    )

    assert outside.exists(), (
        f"purge deleted a file outside the project (run stage: "
        f"{getattr(outcome.result, 'stage', None)}, error={outcome.error!r})"
    )
