from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from handuflow.platform.storage.base import StorageProvider
from handuflow.platform.storage.path import StoragePath


def test_delete_removes_existing_file(
    storage: StorageProvider,
    tmp_path: Path,
) -> None:
    """
    delete() should remove an existing file.
    """
    file = tmp_path / "sample.txt"
    file.write_text("Handuflow")

    path = StoragePath(str(file))

    storage.delete(path)

    assert storage.exists(path) is False


def test_delete_removes_existing_directory(
    storage: StorageProvider,
    tmp_path: Path,
) -> None:
    """
    delete() should remove an existing directory and its contents.
    """
    directory = tmp_path / "data"
    directory.mkdir()
    (directory / "nested.txt").write_text("Handuflow")

    path = StoragePath(str(directory))

    storage.delete(path)

    assert storage.exists(path) is False


def test_delete_of_a_folder_another_process_deletes_first(
    storage: StorageProvider,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Regression for L-25: the folder disappears between the look and the deletion. Two runs of
    one project that purged the same expired log folder: one stopped with LOGGER_ERROR.
    """
    directory = tmp_path / "data"
    directory.mkdir()
    (directory / "nested.txt").write_text("Handuflow")
    real = shutil.rmtree

    def other_process_first(path: Path, **options: object) -> None:
        real(path, **options)
        real(path, **options)

    monkeypatch.setattr(shutil, "rmtree", other_process_first)

    storage.delete(StoragePath(str(directory)))

    assert not directory.exists()


@pytest.mark.parametrize("kind", ["file", "link"])
def test_delete_of_a_file_another_process_deletes_first(
    storage: StorageProvider, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """The same for a file and for a symbolic link."""
    path = tmp_path / "x"
    if kind == "file":
        path.write_text("Handuflow")
    else:
        path.symlink_to(tmp_path / "nowhere")
    real = Path.unlink

    def other_process_first(self: Path) -> None:
        real(self)
        real(self)

    monkeypatch.setattr(Path, "unlink", other_process_first)

    storage.delete(StoragePath(str(path)))

    assert not path.is_symlink() and not path.exists()


def test_delete_still_reports_a_folder_it_could_not_delete(
    storage: StorageProvider, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only a path that is gone counts as deleted."""

    def fail(path: Path, **_options: object) -> None:
        raise FileNotFoundError(path)

    monkeypatch.setattr(shutil, "rmtree", fail)

    with pytest.raises(FileNotFoundError):
        storage.delete(StoragePath(str(tmp_path)))
