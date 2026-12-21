"""Stage 1.4b: the "rotating" log file, rolled over at max_bytes.

Most tests use max_bytes=10, backup_count=2 and log_format=%(message)s, so
each 4-letter message is a 5-byte line and two lines fill the file exactly.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

from handuflow.platform.logging import StorageRotatingFileHandler

ROTATING = {
    "type": "rotating",
    "log_format": "%(message)s",
    "max_bytes": "10",
    "backup_count": "2",
}


def _rotating_dir(make_hf_dir: Callable[..., Path], **logging_overrides: str) -> Path:
    return make_hf_dir(overrides={"LOGGING": {**ROTATING, **logging_overrides}})


def _log(context: Any, *messages: str) -> None:
    for message in messages:
        context.logging.logger.info(message)


def _base(hf_dir: Path) -> Path:
    return hf_dir / "logs" / "hf_log.log"


def _backup(hf_dir: Path, index: int) -> Path:
    return hf_dir / "logs" / f"hf_log.log.{index}"


def _text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def test_rotating_log_has_a_fixed_path_without_date_folders(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    The file should be logs/<log_file_name>.log, with no date folders and no run_id.
    """
    hf_dir = _rotating_dir(make_hf_dir)
    _, context = configure(hf_dir)

    _log(context, "aaaa")

    handler = next(
        handler
        for handler in context.logging.logger.handlers
        if isinstance(handler, StorageRotatingFileHandler)
    )
    assert handler.path.uri == str(_base(hf_dir))
    assert [path.name for path in (hf_dir / "logs").iterdir()] == ["hf_log.log"]


def test_file_may_reach_exactly_max_bytes_without_rotating(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Rotation happens only when a record would push the file past max_bytes.
    """
    hf_dir = _rotating_dir(make_hf_dir)
    _, context = configure(hf_dir)

    _log(context, "aaaa", "bbbb")

    assert _text(_base(hf_dir)) == "aaaa\nbbbb\n"
    assert not _backup(hf_dir, 1).exists()


def test_record_that_would_exceed_max_bytes_rotates_first(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    The full file should move to .1, and the new record should start a fresh file.
    """
    hf_dir = _rotating_dir(make_hf_dir)
    _, context = configure(hf_dir)

    _log(context, "aaaa", "bbbb", "cccc")

    assert _text(_backup(hf_dir, 1)) == "aaaa\nbbbb\n"
    assert _text(_base(hf_dir)) == "cccc\n"


def test_backups_shift_and_the_oldest_is_dropped(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    With backup_count=2, older backups should shift .1 -> .2 and nothing goes past .2.
    """
    hf_dir = _rotating_dir(make_hf_dir)
    _, context = configure(hf_dir)

    _log(context, "aaaa", "bbbb", "cccc", "dddd", "eeee", "ffff", "gggg")

    assert _text(_base(hf_dir)) == "gggg\n"
    assert _text(_backup(hf_dir, 1)) == "eeee\nffff\n"
    assert _text(_backup(hf_dir, 2)) == "cccc\ndddd\n"
    assert not _backup(hf_dir, 3).exists()


def test_zero_backup_count_discards_the_full_file(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    With backup_count=0, rotation should start a new file and keep no backups.
    """
    hf_dir = _rotating_dir(make_hf_dir, backup_count="0")
    _, context = configure(hf_dir)

    _log(context, "aaaa", "bbbb", "cccc")

    assert _text(_base(hf_dir)) == "cccc\n"
    assert [path.name for path in (hf_dir / "logs").iterdir()] == ["hf_log.log"]


def test_zero_max_bytes_never_rotates(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    max_bytes=0 should turn rotation off.
    """
    hf_dir = _rotating_dir(make_hf_dir, max_bytes="0")
    _, context = configure(hf_dir)
    messages = ["aaaa", "bbbb", "cccc", "dddd", "eeee", "ffff", "gggg"]

    _log(context, *messages)

    assert _text(_base(hf_dir)) == "".join(f"{message}\n" for message in messages)
    assert not _backup(hf_dir, 1).exists()


def test_record_larger_than_max_bytes_is_written_whole(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    A single record longer than max_bytes should be neither dropped nor split.
    """
    hf_dir = _rotating_dir(make_hf_dir)
    _, context = configure(hf_dir)
    long_message = "x" * 25

    _log(context, "aaaa", long_message)

    assert _text(_backup(hf_dir, 1)) == "aaaa\n"
    assert _text(_base(hf_dir)) == f"{long_message}\n"


def test_max_bytes_counts_encoded_bytes_not_characters(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    "ééé" is 3 characters but 7 bytes with its newline, so two of them exceed 10 bytes.
    """
    hf_dir = _rotating_dir(make_hf_dir)
    _, context = configure(hf_dir)

    _log(context, "ééé", "ééé")

    assert _text(_backup(hf_dir, 1)) == "ééé\n"
    assert _text(_base(hf_dir)) == "ééé\n"


def test_runs_append_to_the_same_file(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    A later run should append to the existing rotating file, not replace it.
    """
    hf_dir = _rotating_dir(make_hf_dir)

    _, first_context = configure(hf_dir)
    _log(first_context, "run1")
    _, second_context = configure(hf_dir)
    _log(second_context, "run2")

    assert _text(_base(hf_dir)) == "run1\nrun2\n"


def test_retention_does_not_apply_to_rotating_logs(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Only the standard handler purges dated folders; rotating logging leaves them alone.
    """
    hf_dir = _rotating_dir(make_hf_dir, log_retention_days="7")
    old_day = hf_dir / "logs" / "2020" / "01" / "01"
    old_day.mkdir(parents=True)
    (old_day / "old.log").write_text("old\n", encoding="utf-8")

    configure(hf_dir)

    assert (old_day / "old.log").is_file()


def test_concurrent_writes_lose_no_lines_across_rotations(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Records from 4 threads should each land in exactly one of the rotated files.
    """
    threads_count, lines_per_thread = 4, 25
    hf_dir = _rotating_dir(make_hf_dir, max_bytes="70", backup_count="50")
    _, context = configure(hf_dir)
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

    lines = [line for path in (hf_dir / "logs").iterdir() for line in _text(path).splitlines()]
    expected = [f"t{t}-{n:03d}" for t in range(threads_count) for n in range(lines_per_thread)]
    assert sorted(lines) == sorted(expected)
    assert _backup(hf_dir, 1).exists()
