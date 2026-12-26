"""Build the app for the system this runs on, in a virtual environment with
``requirements-build.txt`` and handu-flow installed:

    python packaging/build.py --work <temporary folder> --out <result folder>

Result: a zip on Windows (``installer.iss`` makes the installer from the same folder), a disk
image on macOS, a tar.xz and a deb on Linux. The built app stays in ``<temporary folder>/dist``.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import tarfile
from importlib.metadata import distribution
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NAME = "handu-flow-configurator"
BUNDLED = (
    "handu-flow", "PyYAML", "pywebview", "bottle", "proxy_tools", "typing_extensions",
    "pyinstaller",
    *{
        "win32": ("pythonnet", "clr_loader", "cffi", "pycparser"),
        "darwin": (
            "pyobjc-core", "pyobjc-framework-Cocoa", "pyobjc-framework-Quartz",
            "pyobjc-framework-WebKit", "pyobjc-framework-security",
            "pyobjc-framework-UniformTypeIdentifiers",
        ),
    }.get(sys.platform, ("QtPy", "packaging")),
)  # fmt: skip
# Never needed: Spark (the app must work without it), and parts of Python for other uses.
EXCLUDED = (
    "pyspark", "delta", "py4j", "tkinter", "unittest", "pydoc", "doctest", "pdb", "sqlite3",
    "setuptools", "pip", "numpy", "pandas", "PIL", "cefpython3", "gi",
    "PyQt5", "PyQt6", "PySide2",
    *(() if sys.platform.startswith("linux") else ("qtpy", "PySide6")),
)  # fmt: skip


# These packages hold no licence text. That of proxy_tools is in the notices file. The others are
# parts of PyObjC, whose one text (the same file in its sources) comes with the Cocoa package.
WITHOUT_LICENCE_FILE = {
    "proxy_tools": None,
    "pyobjc-core": "pyobjc-framework-Cocoa",
    "pyobjc-framework-security": "pyobjc-framework-Cocoa",
    "pyobjc-framework-UniformTypeIdentifiers": "pyobjc-framework-Cocoa",
}


def library_modules() -> list[str]:
    """handu-flow's configuration and validation modules, found without importing it."""

    spec = importlib.util.find_spec("handuflow")
    if spec is None or not spec.submodule_search_locations:
        raise SystemExit("handu-flow is not installed in this environment.")
    base = Path(next(iter(spec.submodule_search_locations)))
    files = [base / "_version.py"]
    files += [*(base / "platform").rglob("*.py"), *(base / "dataclasses").rglob("*.py")]
    names = (path.relative_to(base).with_suffix("").parts for path in files if path.exists())
    return sorted({".".join(("handuflow", *parts)).removesuffix(".__init__") for parts in names})


def version_file(work: Path, version: str) -> Path:
    numbers = ", ".join([*version.split("."), "0"])
    strings = "".join(
        f"StringStruct({key!r}, {value!r}), "
        for key, value in {
            "FileDescription": "handu-flow configurator",
            "ProductName": "handu-flow configurator",
            "FileVersion": version,
            "ProductVersion": version,
            "LegalCopyright": "MIT licence; see the licenses folder",
        }.items()
    )
    path = work / "version.txt"
    path.write_text(
        f"VSVersionInfo(ffi=FixedFileInfo(filevers=({numbers}), prodvers=({numbers})), "
        f"kids=[StringFileInfo([StringTable('040904B0', [{strings}])]), "
        "VarFileInfo([VarStruct('Translation', [1033, 1200])])])",
        encoding="utf-8",
    )
    return path


def copy_licences(target: Path) -> None:
    target.mkdir()
    shutil.copy(ROOT / "THIRD_PARTY_NOTICES.txt", target)
    version = f"python{sys.version_info[0]}.{sys.version_info[1]}"
    places = (Path(sys.base_prefix) / "LICENSE.txt", Path(os.__file__).parent / "LICENSE.txt")
    found_here = [place for place in places if place.is_file()]
    if not found_here:
        raise SystemExit(f"No licence file of {version}")
    shutil.copy(found_here[0], target / "Python-LICENSE.txt")
    if sys.platform.startswith("linux"):  # the Qt packages hold no licence texts
        for file in sorted((ROOT / "packaging" / "licenses").iterdir()):
            shutil.copy(file, target)
    for name in BUNDLED:
        found = [
            file
            for file in distribution(name).files or []
            if ".dist-info" in str(file) and re.search(r"licen[cs]e|copying", file.name, re.I)
        ]
        if not found and name in WITHOUT_LICENCE_FILE:
            same = WITHOUT_LICENCE_FILE[name]
            if same is None or same in BUNDLED:  # a package that is copied, or stops the build
                continue
        if not found:
            raise SystemExit(f"No licence file in {name}")
        for file in found:
            shutil.copy(str(file.locate()), target / f"{name}-{file.name}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    options = parser.parse_args()
    if sys.platform.startswith("linux") and not (shutil.which("dpkg") and shutil.which("xz")):
        raise SystemExit("Build the Linux app on Debian or Ubuntu, with xz installed.")
    work, out = options.work.resolve(), options.out.resolve()
    work.mkdir(parents=True, exist_ok=True)
    out.mkdir(parents=True, exist_ok=True)
    # Otherwise PyInstaller keeps a cache in the user's profile.
    os.environ["PYINSTALLER_CONFIG_DIR"] = str(work / "cache")

    source = (ROOT / "handuflow_configurator" / "__init__.py").read_text(encoding="utf-8")
    match = re.search(r'__version__ = "([\d.]+)"', source)
    assert match is not None
    start = work / "start.py"
    start.write_text(
        "import sys\nfrom handuflow_configurator.__main__ import main\nsys.exit(main())\n",
        encoding="utf-8",
    )

    from PyInstaller.__main__ import run

    settings = {
        "name": NAME,
        "version": match[1],
        "root": str(ROOT),
        "start": str(start),
        "version_file": str(version_file(work, match[1])),
        "hidden": library_modules(),
        "excluded": list(EXCLUDED),
    }
    (work / "settings.json").write_text(json.dumps(settings), encoding="utf-8")
    os.environ["HF_BUILD_SETTINGS"] = str(work / "settings.json")
    run(
        [
            str(ROOT / "packaging" / "app.spec"), "--noconfirm", "--clean", "--log-level", "WARN",
            "--distpath", str(work / "dist"), "--workpath", str(work / "build"),
        ]
    )  # fmt: skip
    result = package(work / "dist", out, match[1])
    print(result)
    if sys.platform.startswith("linux"):
        print(debian_package(work / "dist" / NAME, work / "deb", out, match[1]))


def system_libraries(folder: Path, work: Path, target: Path) -> None:
    """Name the package of every library taken from this system, and copy its licence."""

    copied = json.loads((work / "system-libraries.json").read_text(encoding="utf-8"))
    lines, copyrights = [], {}
    for name, source in sorted(copied.items()):
        package = ""
        # Since /lib is a link to /usr/lib, dpkg may know the file under either name.
        for path in (source, source.removeprefix("/usr"), str(Path(source).resolve())):
            found = subprocess.run(["dpkg", "-S", path], capture_output=True, text=True, timeout=60)
            if found.returncode == 0:
                package = found.stdout.splitlines()[0].rsplit(": ", 1)[0].split(",")[0]
                break
        else:
            raise SystemExit(f"No package owns {source}")
        version = subprocess.run(
            ["dpkg-query", "-W", "-f", "${Version}", package],
            capture_output=True, text=True, check=True, timeout=60,
        ).stdout  # fmt: skip
        lines.append(f"{name}  {package} {version}")
        copyrights[package.split(":")[0]] = None
    for package in copyrights:
        file = Path("/usr/share/doc") / package / "copyright"
        if not file.is_file():
            raise SystemExit(f"No licence of {package}")
        shutil.copy(file, target / f"{package}-copyright.txt")
    (target / "system-libraries.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


def package(built: Path, out: Path, version: str) -> Path:
    folder = built / NAME
    machine = {"amd64": "x64", "x86_64": "x64", "aarch64": "arm64"}.get(
        platform.machine().lower(), platform.machine().lower()
    )
    if sys.platform == "win32":
        copy_licences(folder / "licenses")
        archive = out / f"{NAME}-{version}-win64"
        return Path(shutil.make_archive(str(archive), "zip", folder.parent, NAME))
    if sys.platform == "darwin":
        image = built / "image"
        shutil.rmtree(image, ignore_errors=True)  # of an earlier build
        image.mkdir()
        shutil.move(built / f"{NAME}.app", image / f"{NAME}.app")
        copy_licences(image / "licenses")
        (image / "Applications").symlink_to("/Applications")
        target = out / f"{NAME}-{version}-macos-{machine}.dmg"
        subprocess.run(
            ["hdiutil", "create", "-volname", NAME, "-srcfolder", str(image), "-ov",
             "-format", "UDZO", str(target)],
            check=True, timeout=600,
        )  # fmt: skip
        return target
    copy_licences(folder / "licenses")
    system_libraries(folder, built.parent, folder / "licenses")
    shutil.copy(ROOT / "packaging" / "install-linux.sh", folder / "install.sh")
    (folder / "install.sh").chmod(0o755)
    target = out / f"{NAME}-{version}-linux-{machine}.tar.xz"
    # The xz program uses all processors; Python's own xz only one, for minutes.
    with target.open("wb") as result:
        packer = subprocess.Popen(["xz", "-6", "-T0"], stdin=subprocess.PIPE, stdout=result)
        with tarfile.open(fileobj=packer.stdin, mode="w|") as archive_file:
            archive_file.add(folder, NAME)
        assert packer.stdin is not None
        packer.stdin.close()
    if packer.wait(timeout=600):
        raise SystemExit("xz failed")
    return target


# What the app takes from the system instead of bringing it along. The workflow installs the
# package on systems that have nothing else, and looks for a library that is missing.
DEBIAN_NEEDS = (
    "libdrm2", "libegl1", "libgbm1", "libgcc-s1", "libgl1", "libstdc++6", "libwayland-client0",
    "libwayland-cursor0", "libwayland-egl1", "libwayland-server0", "libxcb-dri3-0", "libxcb1",
)  # fmt: skip


def debian_package(folder: Path, stage: Path, out: Path, version: str) -> Path:
    """A package for Debian, Ubuntu and their relatives, for all users of a computer. It runs no
    script when it is installed or removed."""

    shutil.rmtree(stage, ignore_errors=True)  # of an earlier build
    app = stage / "opt" / NAME
    # install.sh is for the tar.xz: it copies the app into one user's own folder.
    shutil.copytree(
        folder, app, symlinks=True,
        ignore=lambda place, names: ["install.sh"] if Path(place) == folder else [],
    )  # fmt: skip
    # Qt's browser creates this empty folder when root starts the app. As a part of the package
    # it does not stay behind when the package is removed.
    (app / "_internal/PySide6/Qt/resources/locales").mkdir(parents=True, exist_ok=True)
    (stage / "usr" / "bin").mkdir(parents=True)
    (stage / "usr" / "bin" / NAME).symlink_to(f"/opt/{NAME}/{NAME}")
    texts = {
        f"usr/share/applications/{NAME}.desktop": f"""\
[Desktop Entry]
Type=Application
Name=handu-flow configurator
Comment=Edit the configuration of a handu-flow project
Exec=/opt/{NAME}/{NAME}
Icon=/opt/{NAME}/_internal/handuflow_configurator/ui/logo.png
Terminal=false
Categories=Development;Database;
""",
        f"usr/share/doc/{NAME}/copyright": (
            (ROOT.parent / "LICENSE").read_text(encoding="utf-8")
            + f"\nThe licences of the parts from others are in /opt/{NAME}/licenses.\n"
        ),
    }
    for name, text in texts.items():
        (stage / name).parent.mkdir(parents=True)
        (stage / name).write_text(text, encoding="utf-8")

    machine = subprocess.run(
        ["dpkg", "--print-architecture"], capture_output=True, text=True, check=True, timeout=60
    ).stdout.strip()
    # A Linux program needs at least the C library of the system it was built on.
    needs = ", ".join([f"libc6 (>= {platform.libc_ver()[1]})", *DEBIAN_NEEDS])
    size = 0
    for path in stage.rglob("*"):
        if path.is_symlink():
            continue
        # The rights of the user who builds must not reach the computers of others.
        path.chmod(0o755 if path.is_dir() or path.stat().st_mode & 0o100 else 0o644)
        size += path.stat().st_size if path.is_file() else 0
    stage.chmod(0o755)
    (stage / "DEBIAN").mkdir(mode=0o755)
    (stage / "DEBIAN" / "control").write_text(
        f"""\
Package: {NAME}
Version: {version}
Architecture: {machine}
Maintainer: handu-flow <hhandoo@users.noreply.github.com>
Installed-Size: {size // 1024}
Depends: {needs}
Section: database
Priority: optional
Homepage: https://hhandoo.github.io/handu-flow/
Description: Edit the configuration of a handu-flow project
 Edits the configuration of a handu-flow project (Framework for Lakehouse Orchestration and
 Workflows) in forms, and checks it with handu-flow's own validation. It runs no loads.
""",
        encoding="utf-8",
    )
    label = {"amd64": "x64"}.get(machine, machine)
    target = out / f"{NAME}-{version}-linux-{label}.deb"
    subprocess.run(
        ["dpkg-deb", "--root-owner-group", "-Zxz", "--build", str(stage), str(target)],
        check=True, timeout=900,
    )  # fmt: skip
    return target


if __name__ == "__main__":
    main()
