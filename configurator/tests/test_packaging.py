"""The Debian package, built from a small stand-in for the app."""

from __future__ import annotations

import importlib.util
import io
import os
import shutil
import subprocess
import tarfile
from pathlib import Path

import pytest

BUILD = Path(__file__).resolve().parents[1] / "packaging" / "build.py"
NAME = "handu-flow-configurator"

pytestmark = pytest.mark.skipif(shutil.which("dpkg-deb") is None, reason="needs dpkg-deb")


def show(*command: str) -> str:
    return subprocess.run(command, capture_output=True, text=True, check=True, timeout=60).stdout


@pytest.fixture
def package(tmp_path: Path) -> Path:
    spec = importlib.util.spec_from_file_location("app_build", BUILD)
    assert spec is not None and spec.loader is not None
    build = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(build)
    app = tmp_path / NAME
    (app / "_internal").mkdir(parents=True)
    for name, mode in ((NAME, 0o775), ("install.sh", 0o755), ("_internal/data.txt", 0o666)):
        (app / name).write_text("x" * 3000, encoding="utf-8")
        (app / name).chmod(mode)
    (app / "_internal" / "install.sh").write_text("a part of the app", encoding="utf-8")
    (app / "_internal" / "link.so").symlink_to("data.txt")
    (app / "_internal").chmod(0o777)
    out = tmp_path / "out"
    out.mkdir()
    return build.debian_package(app, tmp_path / "stage", out, "1.2.3")


def test_control_file(package: Path) -> None:
    assert package.name.startswith(f"{NAME}-1.2.3-linux-") and package.suffix == ".deb"
    fields = {field: show("dpkg-deb", "-f", str(package), field).strip() for field in (
        "Package", "Version", "Architecture", "Depends", "Installed-Size")}  # fmt: skip
    assert (fields["Package"], fields["Version"]) == (NAME, "1.2.3")
    assert fields["Architecture"] == show("dpkg", "--print-architecture").strip()
    assert fields["Depends"].startswith("libc6 (>= 2.") and "libegl1" in fields["Depends"]
    assert int(fields["Installed-Size"]) >= 5
    # Nothing runs as root when it is installed or removed.
    done = subprocess.run(
        ["dpkg-deb", "--ctrl-tarfile", str(package)], capture_output=True, check=True, timeout=60
    )
    with tarfile.open(fileobj=io.BytesIO(done.stdout)) as control:
        assert sorted(Path(name).name for name in control.getnames()) == ["", "control"]


def test_files_and_their_rights(package: Path, tmp_path: Path) -> None:
    lines = show("dpkg-deb", "-c", str(package)).splitlines()
    assert lines and all(line.split()[1] == "root/root" for line in lines)
    # Only root may write: neither the group nor others, whatever the builder's rights were.
    assert all(line[0] == "l" or (line[5], line[8]) == ("-", "-") for line in lines)
    unpacked = tmp_path / "unpacked"
    subprocess.run(["dpkg-deb", "-x", str(package), str(unpacked)], check=True, timeout=60)
    app = unpacked / "opt" / NAME
    assert os.access(app / NAME, os.X_OK) and not os.access(app / "_internal/data.txt", os.X_OK)
    assert not (app / "install.sh").exists() and (app / "_internal" / "install.sh").is_file()
    assert os.readlink(app / "_internal" / "link.so") == "data.txt"
    assert os.readlink(unpacked / "usr/bin" / NAME) == f"/opt/{NAME}/{NAME}"
    entry = unpacked / f"usr/share/applications/{NAME}.desktop"
    assert f"Exec=/opt/{NAME}/{NAME}\n" in entry.read_text(encoding="utf-8")
    if shutil.which("desktop-file-validate"):
        subprocess.run(["desktop-file-validate", str(entry)], check=True, timeout=60)
    text = (unpacked / f"usr/share/doc/{NAME}/copyright").read_text(encoding="utf-8")
    assert "MIT License" in text and f"/opt/{NAME}/licenses" in text
