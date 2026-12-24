"""The shared temp directory used for every log write, and file modes (C60).

Every log record is written by StorageProvider.write_safe(): the whole log is written to
``<tempfile.gettempdir()>/handuflow/<uuid>`` and then moved over the log file. Here
``tempfile.gettempdir`` is redirected to a folder in tmp_path, so the real /tmp is never
touched.

Contract: docs/CONFIGURATION.md [LOGGING] "Log files are written to
<project>/<log_directory_name>/YYYY/MM/DD/<log_file_name>_<run_id>.log"; SECURITY.md has
no statement about temp files or permissions. Invariants, not stated in docs:
1. the run's log is written whatever exists in the machine's shared temp directory;
2. log content is never written into a directory owned by another user;
3. a log of a project kept private (mode 0700) is never readable by other local users,
   not even transiently through the temp copy.
"""

from __future__ import annotations

import os
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from hf_qa_helpers import World, close_logger, unique_tag
from hf_qa_security_helpers import mode_of, record_evidence, write_minimal_config

from handuflow.platform.configurator import SystemConfigurator
from handuflow.platform.storage.providers.local import LocalStorageProvider

MARKER = "HFQA-SEC-MARKER-c60"
OTHER_UID = 65534  # "nobody"


@pytest.fixture
def fake_tmp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    systmp = tmp_path / "systmp"
    systmp.mkdir()
    monkeypatch.setattr(tempfile, "gettempdir", lambda: str(systmp))
    return systmp


@pytest.fixture
def umask_022() -> Iterator[None]:
    previous = os.umask(0o022)
    yield
    os.umask(previous)


@pytest.fixture
def move_spy(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Record, for every move, the temp file's and its directory's owner and mode."""
    seen: list[dict[str, Any]] = []
    original = LocalStorageProvider.move

    def spy(self, source, destination, **kwargs):  # noqa: ANN001
        src = Path(source.uri)
        if src.exists():
            seen.append(
                {
                    "temp_file": str(src),
                    "temp_file_mode": oct(mode_of(src)),
                    "temp_dir": str(src.parent),
                    "temp_dir_mode": oct(mode_of(src.parent)),
                    "temp_dir_uid": os.stat(src.parent).st_uid,
                    "destination": destination.uri,
                }
            )
        return original(self, source, destination, **kwargs)

    monkeypatch.setattr(LocalStorageProvider, "move", spy)
    return seen


def _configure_and_log(world: World, root: Path, name: str) -> Path:
    configurator = SystemConfigurator(str(root), world.spark)
    context = configurator.configure()
    try:
        context.logging.logger.info(MARKER)
    finally:
        close_logger(name)
    return root / "logs"


def _project(tmp_path: Path, world: World) -> tuple[Path, str]:
    name = f"HFQA{unique_tag()}"
    return write_minimal_config(
        tmp_path / "project", system_name=name, staging_db=world.staging_db
    ), name


def test_log_is_written_even_when_the_shared_temp_path_is_taken(
    world: World, tmp_path: Path, fake_tmp: Path
) -> None:
    """Regression for QA defect C60 (fixed). Another program (or user) owns the predictable path
    ``<tmp>/handuflow`` (here: a regular file). Expected: the run's log file exists and
    holds the logged line. Current code: every write_safe() fails, the handler swallows
    the error (logging.Handler.handleError), and the run has no log file at all.
    """
    (fake_tmp / "handuflow").write_text("not a directory", encoding="utf-8")
    root, name = _project(tmp_path, world)

    logs = _configure_and_log(world, root, name)

    texts = [p.read_text(encoding="utf-8") for p in logs.rglob("*.log")]
    assert any(MARKER in t for t in texts), f"log files: {list(logs.rglob('*'))}"


@pytest.mark.skipif(
    os.geteuid() != 0,
    reason="needs root: only root can create a directory owned by another user (os.chown)",
)
def test_log_content_is_never_written_into_a_temp_dir_owned_by_another_user(
    world: World, tmp_path: Path, fake_tmp: Path, move_spy: list[dict[str, Any]]
) -> None:
    """Regression for QA defect C60 (fixed). A local user pre-creates ``<tmp>/handuflow`` (owner uid 65534,
    mode 0777). Expected: handu-flow never writes log content into that directory (it
    checks ownership or uses a private temp location). Current code uses it as is: the
    owner can read and replace every temp copy of the log.
    """
    shared = fake_tmp / "handuflow"
    shared.mkdir()
    os.chown(shared, OTHER_UID, OTHER_UID)
    os.chmod(shared, 0o777)
    root, name = _project(tmp_path, world)

    _configure_and_log(world, root, name)

    foreign = [m for m in move_spy if m["temp_dir_uid"] != os.getuid()]
    assert move_spy, "no write_safe() move observed: the spy did not see the log writes"
    assert foreign == [], f"log content went through another user's directory: {foreign[:2]}"


def test_private_project_log_is_not_readable_by_other_users_through_the_temp_copy(
    world: World, tmp_path: Path, fake_tmp: Path, umask_022: None, move_spy: list[dict[str, Any]]
) -> None:
    """Regression for QA defect C60 (fixed). The project directory is private (0700), so its log files are
    unreachable for other users. With the common umask 022 every temp copy is created
    0644 in a 0755 ``<tmp>/handuflow``: a full copy of the log is world-readable while
    it exists. Expected: no temp copy is readable by others (file without o+r, or a
    directory others cannot enter). Modes are recorded in evidence/security/c60_modes.json.
    """
    root, name = _project(tmp_path, world)
    os.chmod(root, 0o700)

    logs = _configure_and_log(world, root, name)

    final_logs = sorted(logs.rglob("*.log"))
    record_evidence(
        "c60_modes",
        {
            "umask": "0o022",
            "observed_moves": move_spy[:3],
            "final_log_files": [
                (str(p.relative_to(tmp_path)), oct(mode_of(p))) for p in final_logs
            ],
            # Evidence only: the fixed <tmp>/handuflow is gone once C60 is fixed.
            "shared_temp_dir_mode": (
                oct(mode_of(fake_tmp / "handuflow")) if (fake_tmp / "handuflow").exists() else None
            ),
            "temp_dirs_used": sorted({m["temp_dir"] for m in move_spy}),
        },
    )
    assert move_spy, "no write_safe() move observed"
    exposed = [
        m
        for m in move_spy
        if int(m["temp_file_mode"], 8) & 0o004 and int(m["temp_dir_mode"], 8) & 0o001
    ]
    assert exposed == [], f"world-readable temp copies of a private log: {exposed[:2]}"
