"""append(), size(), is_symlink(), symlink-safe delete() and the private temp directory.

Regressions for QA defects C58 (append instead of rewrite), C59 (symlinks) and C60
(no shared, predictable temp directory).
"""

from __future__ import annotations

import os
import stat
import tempfile
from pathlib import Path

import pytest

from handuflow.platform.exceptions.domains.storage import StorageError
from handuflow.platform.exceptions.errors.storage import StorageErrors
from handuflow.platform.storage.base import StorageProvider
from handuflow.platform.storage.path import StoragePath
from handuflow.platform.storage.providers import local as local_module


def test_append_creates_then_appends(storage: StorageProvider, tmp_path: Path) -> None:
    path = StoragePath(str(tmp_path / "dir" / "file.log"))

    storage.append(path, b"one\n")
    storage.append(path, b"two\n")

    assert (tmp_path / "dir" / "file.log").read_bytes() == b"one\ntwo\n"
    assert storage.size(path) == 8


def test_append_to_an_existing_file_does_not_rewrite_it(
    storage: StorageProvider, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "file.log"
    target.write_bytes(b"x" * 1000)
    calls: list[str] = []
    monkeypatch.setattr(type(storage), "read", lambda *a, **k: calls.append("read") or b"")
    monkeypatch.setattr(type(storage), "write_safe", lambda *a, **k: calls.append("write_safe"))

    storage.append(StoragePath(str(target)), b"end\n")

    assert calls == []
    assert target.read_bytes() == b"x" * 1000 + b"end\n"


def test_is_symlink_and_delete_of_a_link_keeps_the_target(
    storage: StorageProvider, tmp_path: Path
) -> None:
    target = tmp_path / "target"
    target.mkdir()
    (target / "keep.txt").write_text("keep", encoding="utf-8")
    link = tmp_path / "link"
    os.symlink(target, link)

    assert storage.is_symlink(StoragePath(str(link)))
    assert not storage.is_symlink(StoragePath(str(target)))

    storage.delete(StoragePath(str(link)))

    assert not os.path.lexists(link)
    assert (target / "keep.txt").exists()


def test_temp_path_is_in_a_private_directory_not_the_shared_one(
    storage: StorageProvider, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    systmp = tmp_path / "systmp"
    systmp.mkdir()
    (systmp / "handuflow").write_text("squatted", encoding="utf-8")
    monkeypatch.setattr(tempfile, "gettempdir", lambda: str(systmp))

    temp = Path(storage.create_temp_path(StoragePath(str(tmp_path / "out.log"))).uri)

    directory = temp.parent
    info = directory.lstat()
    assert directory.parent == systmp
    assert directory.name != "handuflow"
    assert stat.S_ISDIR(info.st_mode)
    assert info.st_uid == os.getuid()
    assert stat.S_IMODE(info.st_mode) == 0o700
    assert not temp.exists()


def test_temp_directory_is_recreated_when_removed(
    storage: StorageProvider, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    systmp = tmp_path / "systmp"
    systmp.mkdir()
    monkeypatch.setattr(tempfile, "gettempdir", lambda: str(systmp))
    first = Path(storage.create_temp_path(StoragePath(str(tmp_path / "a"))).uri).parent
    first.rmdir()

    second = Path(storage.create_temp_path(StoragePath(str(tmp_path / "a"))).uri).parent

    assert second.is_dir()


def test_temp_directory_opened_to_others_is_refused_loudly(
    storage: StorageProvider, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    systmp = tmp_path / "systmp"
    systmp.mkdir()
    monkeypatch.setattr(tempfile, "gettempdir", lambda: str(systmp))
    directory = Path(storage.create_temp_path(StoragePath(str(tmp_path / "a"))).uri).parent
    directory.chmod(0o777)

    with pytest.raises(StorageError) as exc_info:
        storage.write_safe(StoragePath(str(tmp_path / "a")), b"data")

    assert exc_info.value.code == StorageErrors.UNSAFE_TEMP_DIRECTORY.code
    assert not (tmp_path / "a").exists()
    directory.chmod(0o700)


def test_temp_directory_replaced_by_a_symlink_is_refused(
    tmp_path: Path,
) -> None:
    real = tmp_path / "real"
    real.mkdir(mode=0o700)
    link = tmp_path / "link"
    os.symlink(real, link)

    with pytest.raises(StorageError) as exc_info:
        local_module._check_private_directory(link)

    assert exc_info.value.code == StorageErrors.UNSAFE_TEMP_DIRECTORY.code
