# PyInstaller's description of the app; build.py runs it and passes its settings in a file.
import json
import os
import sys
from pathlib import Path

settings = json.loads(Path(os.environ["HF_BUILD_SETTINGS"]).read_text(encoding="utf-8"))
root = Path(settings["root"])
name = settings["name"]
windows, macos = sys.platform == "win32", sys.platform == "darwin"

analysis = Analysis(
    [settings["start"]],
    pathex=[str(root)],
    datas=[(str(root / "handuflow_configurator" / "ui"), "handuflow_configurator/ui")],
    hiddenimports=settings["hidden"],
    excludes=settings["excluded"],
)


UNUSED = ("qml/", "plugins/platformthemes/", "plugins/printsupport/", "plugins/qmltooling/")


def needed(entry):
    """Without the parts of Qt the window never uses: QML files, the look of the desktop
    (which brings GTK along), printing, and every text but the English one."""

    path = entry[0].replace("\\", "/")
    return not (
        path.startswith(tuple(f"PySide6/Qt/{part}" for part in UNUSED))
        or (path.startswith("PySide6/Qt/translations/") and not path.endswith("/en-US.pak"))
    )


def without_unused(binaries):
    """Also without the libraries that only the unused parts load."""

    from PyInstaller.depend.bindepend import get_imports

    files = {Path(entry[0]).name: entry[1] for entry in binaries if entry[2] != "SYMLINK"}

    def loaded_by(names):
        found, waiting = set(), [name for name in names if name in files]
        while waiting:
            for library, _ in get_imports(files[waiting.pop()]):
                name = Path(library).name
                if name in files and name not in found:
                    found.add(name)
                    waiting.append(name)
        return found

    # The graphics driver of a newer system needs that system's versions of these.
    unused = {"libstdc++.so.6", "libgcc_s.so.1", "libgbm.so.1"}
    unused |= {Path(entry[0]).name for entry in binaries if not needed(entry)}
    candidates = loaded_by(unused)
    drop = unused | (candidates - loaded_by(files.keys() - unused - candidates))
    return [entry for entry in binaries if Path(entry[0]).name not in drop]


analysis.datas = [entry for entry in analysis.datas if needed(entry)]
if not (windows or macos):
    analysis.binaries = without_unused(analysis.binaries)
    # For the list of licences: what comes from this system and not from a Python package.
    system = {
        entry[0]: entry[1]
        for entry in analysis.binaries
        if entry[2] != "SYMLINK" and entry[1].startswith(("/lib", "/usr/lib"))
    }
    Path(os.environ["HF_BUILD_SETTINGS"]).with_name("system-libraries.json").write_text(
        json.dumps(system), encoding="utf-8"
    )
code = PYZ(analysis.pure)


def program(program_name, console):
    return EXE(
        code,
        analysis.scripts,
        [],
        exclude_binaries=True,
        name=program_name,
        console=console,
        upx=False,
        icon=str(root / "packaging" / "app.ico") if windows else None,
        version=settings["version_file"] if windows else None,
    )


programs = [program(name, console=False)]
if windows:
    # An AI application talks to the app over standard input and output, which a Windows
    # program has only when it is built as a console program.
    programs.append(program(f"{name}-console", console=True))

folder = COLLECT(*programs, analysis.binaries, analysis.datas, name=name, upx=False)

if macos:
    BUNDLE(
        folder,
        name=f"{name}.app",
        icon=str(root / "packaging" / "app.icns"),
        bundle_identifier="io.github.hhandoo.handu-flow-configurator",
        version=settings["version"],
        info_plist={
            "CFBundleDisplayName": "handu-flow configurator",
            "NSHighResolutionCapable": True,
            "NSRequiresAquaSystemAppearance": False,
        },
    )
