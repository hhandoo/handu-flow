"""Stage 1.4a: the "standard" log file, dated per run, with retention purge.

The clock is frozen at 2026-12-20 (see conftest.frozen_clock), so with
log_retention_days=7 the cutoff is 2026-12-13: day folders dated before it
are deleted when configure() runs, and the cutoff day itself is kept.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

PLAIN = {"LOGGING": {"log_format": "%(message)s"}}

EXPIRED_DAYS = ["2026/12/12", "2026/11/30", "2025/12/31"]
KEPT_DAYS = ["2026/12/13", "2026/12/19", "2026/12/20"]
NOT_DAY_FOLDERS = ["archive/2020/01/01", "2026/13/01", "2026/02/30", "2026/12/5"]


def _add_day_folders(log_root: Path, folders: list[str]) -> None:
    for folder in folders:
        day = log_root / folder
        day.mkdir(parents=True, exist_ok=True)
        (day / "old.log").write_text("old\n", encoding="utf-8")


def test_log_file_is_dated_and_named_after_the_run(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    standard_log_file: Callable[[Path, str], Path],
) -> None:
    """
    The file should be logs/YYYY/MM/DD/<log_file_name>_<run_id>.log.
    """
    hf_dir = make_hf_dir()
    configurator, context = configure(hf_dir)

    context.logging.logger.info("first line")

    expected = standard_log_file(hf_dir, configurator.run_id)
    assert expected.is_file()
    assert [path for path in (hf_dir / "logs").rglob("*") if path.is_file()] == [expected]


def test_nested_log_directory_is_created(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    A log_directory_name with sub-folders should be created on first write.
    """
    hf_dir = make_hf_dir(overrides={"LOGGING": {"log_directory_name": "var/logs"}})
    configurator, context = configure(hf_dir)

    context.logging.logger.info("nested")

    expected = hf_dir.joinpath("var", "logs", "2026", "12", "20")
    assert (expected / f"hf_log_{configurator.run_id}.log").is_file()


def test_lines_are_appended_in_order(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    standard_log_file: Callable[[Path, str], Path],
) -> None:
    """
    Each record should be appended as its own newline-terminated line.
    """
    hf_dir = make_hf_dir(overrides=PLAIN)
    configurator, context = configure(hf_dir)

    for message in ("first", "second", "third"):
        context.logging.logger.info(message)

    content = standard_log_file(hf_dir, configurator.run_id).read_text(encoding="utf-8")
    assert content == "first\nsecond\nthird\n"


def test_non_ascii_text_is_written_as_utf8(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    standard_log_file: Callable[[Path, str], Path],
) -> None:
    """
    Non-ASCII messages should round-trip through the file as UTF-8.
    """
    message = "Grüße — 日本語 — ✓"
    hf_dir = make_hf_dir(overrides=PLAIN)
    configurator, context = configure(hf_dir)

    context.logging.logger.info(message)

    raw = standard_log_file(hf_dir, configurator.run_id).read_bytes()
    assert raw == f"{message}\n".encode()


def test_each_run_writes_its_own_file(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    standard_log_file: Callable[[Path, str], Path],
) -> None:
    """
    Two runs on the same day should write two files in the same day folder.
    """
    hf_dir = make_hf_dir(overrides=PLAIN)

    first, first_context = configure(hf_dir)
    first_context.logging.logger.info("run one")
    second, second_context = configure(hf_dir)
    second_context.logging.logger.info("run two")

    first_file = standard_log_file(hf_dir, first.run_id)
    second_file = standard_log_file(hf_dir, second.run_id)
    assert sorted(first_file.parent.iterdir()) == sorted([first_file, second_file])
    assert first_file.read_text(encoding="utf-8") == "run one\n"
    assert second_file.read_text(encoding="utf-8") == "run two\n"


def test_expired_day_folders_are_purged_on_configure(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    configure() should delete day folders older than log_retention_days, and keep the rest.
    """
    hf_dir = make_hf_dir(overrides={"LOGGING": {"log_retention_days": "7"}})
    log_root = hf_dir / "logs"
    _add_day_folders(log_root, EXPIRED_DAYS + KEPT_DAYS)

    configure(hf_dir)

    still_there = {day for day in EXPIRED_DAYS + KEPT_DAYS if (log_root / day).exists()}
    assert still_there == set(KEPT_DAYS)
    assert all((log_root / day / "old.log").is_file() for day in KEPT_DAYS)


def test_purge_skips_entries_that_are_not_dated_day_folders(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Non-date folders, impossible dates and stray files under logs/ should be left alone.
    """
    hf_dir = make_hf_dir(overrides={"LOGGING": {"log_retention_days": "7"}})
    log_root = hf_dir / "logs"
    _add_day_folders(log_root, NOT_DAY_FOLDERS)
    (log_root / "2020").write_text("a file, not a year folder\n", encoding="utf-8")
    (log_root / "2026" / "12" / "notes.txt").write_text("notes\n", encoding="utf-8")

    configure(hf_dir)

    assert all((log_root / folder / "old.log").is_file() for folder in NOT_DAY_FOLDERS)
    assert (log_root / "2020").is_file()
    assert (log_root / "2026" / "12" / "notes.txt").is_file()


def test_purge_never_touches_folders_outside_the_log_directory(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Dated folders outside log_directory_name should survive the purge.
    """
    hf_dir = make_hf_dir(overrides={"LOGGING": {"log_retention_days": "7"}})
    _add_day_folders(hf_dir, ["2020/01/01"])
    _add_day_folders(hf_dir / "old_logs", ["2020/01/01"])

    configure(hf_dir)

    assert (hf_dir / "2020" / "01" / "01" / "old.log").is_file()
    assert (hf_dir / "old_logs" / "2020" / "01" / "01" / "old.log").is_file()


@pytest.mark.parametrize("retention", ["0", "-1"])
def test_non_positive_retention_keeps_every_folder(
    retention: str,
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    log_retention_days of 0 or less should turn the purge off.
    """
    hf_dir = make_hf_dir(overrides={"LOGGING": {"log_retention_days": retention}})
    _add_day_folders(hf_dir / "logs", ["2000/01/01", *EXPIRED_DAYS])

    configure(hf_dir)

    for day in ["2000/01/01", *EXPIRED_DAYS]:
        assert (hf_dir / "logs" / day / "old.log").is_file()


def test_concurrent_writes_lose_no_lines(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    standard_log_file: Callable[[Path, str], Path],
) -> None:
    """
    Records logged from 8 threads at once should all reach the file, each exactly once.
    """
    threads_count, lines_per_thread = 8, 50
    hf_dir = make_hf_dir(overrides=PLAIN)
    configurator, context = configure(hf_dir)
    logger = context.logging.logger
    start = threading.Barrier(threads_count)

    def _work(thread_index: int) -> None:
        start.wait()
        for line in range(lines_per_thread):
            logger.info("t%d-%03d", thread_index, line)

    threads = [threading.Thread(target=_work, args=(index,)) for index in range(threads_count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    lines = standard_log_file(hf_dir, configurator.run_id).read_text(encoding="utf-8").splitlines()
    expected = [f"t{t}-{n:03d}" for t in range(threads_count) for n in range(lines_per_thread)]
    assert sorted(lines) == sorted(expected)
