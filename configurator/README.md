# handu-flow configurator

A small Windows app that guides you through the configuration of a handu-flow folder:
`config.ini` and the feed files. It needs neither Spark nor Java.

- **Guided forms** for load type, source, target, keys, partition columns, quality checks
  and maintenance, the leases and the load report, with help beside each field. A text view shows the file itself.
- **handu-flow's own validation**, with its `HF-` error codes, runs on your unsaved
  changes. The app also lists what only a real run can check.
- **Careful saving.** You see the exact changed lines first. Unknown keys, comments
  and formatting stay; only what you remove takes its own comments along. When the form
  cannot make a change without losing a comment, it refuses and points to the text view.
  The file is replaced in one step, the old version is kept, and nothing is saved when
  another program changed the file meanwhile.
- **Configuration only.** It runs no loads, asks for no passwords, and has no telemetry
  and no network code. It opens only `config.ini` and the feed files of the folder you chose.

## Use it

Download it from the [GitHub Releases](https://github.com/hhandoo/handu-flow/releases) that
carry it, and compare the file with `SHA256SUMS.txt`. Unpack `handu-flow-configurator-<version>-win64.zip` and start
`handu-flow-configurator.exe`, or run the installer (per user, no administrator rights).
The app is not signed yet, so Windows may ask you to confirm the first start. It needs the
Microsoft Edge WebView2 Runtime, which Windows 11 includes.

To edit a folder in WSL, choose it under `\\wsl.localhost\`. The app keeps the Linux
permissions of a saved file by running `chmod` in that distribution, and tells you when that
fails. Windows cannot follow Linux links there, so a project with links is shown as "Not
fully checked". The same goes for links that lead out of the folder, which the app never reads.

A folder that already holds other files, such as a new git repository, gets the project in
a subfolder `handuflow_dir`, because handu-flow accepts no other files beside a project's.

| What | Where |
|---|---|
| Previous versions of saved files (the last 20 of each) | `%LOCALAPPDATA%\handu-flow configurator\backups` |
| Recent folders | `%LOCALAPPDATA%\handu-flow configurator\recent.json` |

Backup names start with a number that counts up; the time after it is UTC. Backups are not
kept in the project, because handu-flow rejects names such as
`config.ini.bak` there. Uninstalling leaves them; delete the folder to remove them.

## Run it from source

From `configurator/`, with Python 3.13 or later. On Windows this opens the app; elsewhere
pywebview needs GTK or Qt.

```bash
pip install --no-deps .. && pip install "PyYAML>=6,<7" "pywebview>=6.2,<7"
python -m handuflow_configurator [folder]
python -m handuflow_configurator --self-test    # no window; prints a JSON report
```

## How it works

| File | Content |
|---|---|
| `engine.py` | Runs handu-flow's validators without PySpark, on a read-only view of the folder |
| `yaml_edit.py`, `ini_edit.py` | Change values and leave every other character alone |
| `project.py` | Which files may be opened, saving, conflicts, backups |
| `app.py` | The commands the page can call |
| `guide.py` | Steps, labels and help texts |
| `window.py`, `ui/` | The window (pywebview with WebView2) and the page |

No validation rule is written in the app. `handuflow/__init__.py` imports PySpark, but the
configuration and validation packages only use the name `SparkSession`, in annotations.
`engine.py` therefore loads those packages without running `handuflow/__init__.py`. A test
compares the codes and messages with the library imported normally; it needs PySpark (but
no Java) and is skipped without it.

The page talks to Python through pywebview's in-process bridge. There is no web server.
Every command names the file and the opening it is for, so a late one cannot reach another
file. After the first page, the window refuses to navigate anywhere.

## Test

```bash
python -m pytest configurator/tests -c configurator/pyproject.toml
```

The repository's own `pytest` run does not include these tests. The page has a separate
check that needs Node 22 and an installed Edge or Chrome, which it runs without a window:
see the top of `tests/ui/check.mjs`. On Windows, `HF_TEST_WSL_FOLDER` can name an empty
folder under `\\wsl.localhost\` for the test of a project in WSL. Nothing tests the real
window, the folder dialog or the installer.

## Build

PyInstaller builds only for the system it runs on. The workflow "Configurator (Windows
app)" tests the app and builds the zip and the installer. It runs on each push to `dev` that
changes the app, the workflow or the parts of handu-flow the app contains; once the workflow file is on `main`, it can also be
started from the Actions tab. By hand, on Windows with Python 3.14, from the repository root:

```bash
pip install -r configurator/packaging/requirements-build.txt
pip install --no-deps .
python configurator/packaging/build.py --work <temporary folder> --out configurator/dist
```

`packaging/installer.iss` makes the installer with Inno Setup 6.

Licences of the packaged software: [THIRD_PARTY_NOTICES.txt](THIRD_PARTY_NOTICES.txt).

## Not in this version

Renaming and deleting feeds, forms for files with YAML anchors, aliases or tags (use the
text view), editing SQL files, and choosing light or dark mode (it follows Windows).
