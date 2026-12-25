"""Two runs of one project share its log folder (defect L-25)."""

from __future__ import annotations

import logging
import multiprocessing
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from handuflow.platform.logging import StorageFileHandler, StorageRotatingFileHandler
from handuflow.platform.storage.path import StoragePath
from handuflow.platform.storage.providers.local import LocalStorageProvider

PROCESSES = 4
ROUNDS = 60


def _start_run(directory: str, name: str) -> None:
    handler = StorageFileHandler(
        StoragePath(directory),
        "hf",
        name,
        LocalStorageProvider(),
        log_retention_days=7,
        run_date=datetime(2026, 1, 20),
    )
    handler.emit(logging.LogRecord("t", logging.INFO, "f", 1, f"first line of {name}", None, None))


def _runs(root: str, barrier: Any, errors: Any, worker: int) -> None:
    logging.raiseExceptions = False  # a lost line is found by its missing file
    for number in range(ROUNDS):
        barrier.wait()
        try:
            _start_run(f"{root}/{number}", f"r{worker}")
        except Exception as exc:
            errors.put(repr(exc))


def test_runs_that_start_together_purge_and_create_the_same_day_folders(tmp_path: Path) -> None:
    """Every run starts, writes its first line, and the expired day is gone."""
    for number in range(ROUNDS):
        expired = tmp_path / str(number) / "2026" / "01" / "02"
        expired.mkdir(parents=True)
        for name in range(5):
            (expired / f"{name}.log").write_text("old")
    context = multiprocessing.get_context("spawn")
    barrier, errors = context.Barrier(PROCESSES), context.SimpleQueue()
    workers = [
        context.Process(target=_runs, args=(str(tmp_path), barrier, errors, worker))
        for worker in range(PROCESSES)
    ]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(60)
    assert [worker.exitcode for worker in workers] == [0] * PROCESSES
    assert errors.empty(), errors.get()
    for number in range(ROUNDS):
        month = tmp_path / str(number) / "2026" / "01"
        assert [day.name for day in month.iterdir()] == ["20"]
        assert len(list((month / "20").iterdir())) == PROCESSES


@pytest.mark.parametrize("kind", ["standard", "rotating"])
def test_the_first_line_survives_a_folder_created_by_another_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """Another run creates the folder after this one saw that it was missing."""
    storage = LocalStorageProvider()
    folder = StoragePath(str(tmp_path / "logs"))
    handler: logging.Handler
    if kind == "standard":
        handler = StorageFileHandler(folder, "hf", "run", storage)
    else:
        handler = StorageRotatingFileHandler(StoragePath(f"{folder}/hf.log"), storage, 10_000, 1)
    real = LocalStorageProvider.create_directory

    def other_run_first(self: LocalStorageProvider, path: StoragePath, **kwargs: Any) -> None:
        real(self, path, **kwargs)
        real(self, path, **kwargs)

    monkeypatch.setattr(LocalStorageProvider, "create_directory", other_run_first)
    monkeypatch.setattr(logging, "raiseExceptions", False)

    handler.emit(logging.LogRecord("t", logging.INFO, "f", 1, "first line", None, None))

    (written,) = [p for p in (tmp_path / "logs").rglob("*") if p.is_file()]
    assert "first line" in written.read_text(encoding="utf-8")
