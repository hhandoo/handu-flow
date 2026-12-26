# handu-flow configurator

A desktop app for Windows, macOS and Linux that guides you through the configuration of a
handu-flow folder: `config.ini` and the feed files. It needs neither Spark nor Java.
handuFLOW is the Framework for Lakehouse Orchestration and Workflows, developed by Harsh Handoo.

- **Guided forms** for load type, source, target, keys, partition columns, quality checks
  and maintenance, the leases and the load report, with help beside each field. A text view shows the file itself.
- **handu-flow's own validation**, with its `HF-` error codes, runs on your unsaved
  changes. The app also lists what only a real run can check.
- **Careful saving.** You see the exact changed lines first. Unknown keys, comments
  and formatting stay; only what you remove takes its own comments along. When the form
  cannot make a change without losing a comment, it refuses and points to the text view.
  The file is replaced in one step, the old version is kept, and nothing is saved when
  another program changed the file meanwhile.
- **Export as a zip.** The configuration in one file, to keep or to pass on.
- **AI applications can connect.** Claude Code, Claude Desktop and others can read, check and
  change the project through the app's own MCP server.
- **Configuration only.** It runs no loads, asks for no passwords, and has no telemetry
  and no network code. It edits only `config.ini` and the feed files of the folder you chose.

## Use it

Download it from the [GitHub Releases](https://github.com/hhandoo/handu-flow/releases) and compare
the file with `SHA256SUMS.txt`. Take handu-flow 1.2.0 or newer: the app in 1.1.0 is for Windows
only and does not open its window.

| System | File | How to start it |
|---|---|---|
| Windows | `…-setup.exe` | Run the installer (per user, no administrator rights). |
| Windows | `…-win64.zip` | Unpack it and start `handu-flow-configurator.exe`. |
| macOS, Apple chip | `…-macos-arm64.dmg` | Open it and drag the app to Applications. |
| macOS, Intel | `…-macos-x64.dmg` | The same. |
| Debian, Ubuntu and relatives, x64 | `…-linux-x64.deb` | Install it with `sudo apt install ./…-linux-x64.deb`, for all users of the computer. It is then in the applications menu; `sudo apt remove handu-flow-configurator` takes it out again. |
| Other Linux, x64 | `…-linux-x64.tar.xz` | Unpack it and start `handu-flow-configurator`, or run `./install.sh` to put it into your applications menu (no administrator rights; `./install.sh --remove` takes it out again). |

The app is not signed yet, so the first start needs your consent:

- **Windows** may show "Windows protected your PC". Choose More info, then Run anyway.
- **macOS** refuses the first start. Then open System Settings, Privacy & Security, and choose
  Open Anyway.

On Linux, take one of the two packages. The menu entry made by `install.sh` hides that of the deb,
so before you install the deb, run `~/.local/share/handu-flow-configurator/install.sh --remove`.
That moves the app to `/opt/handu-flow-configurator`: connect your AI applications again with
**Connect AI** and replace their old entry. A new version is a new download; `apt` does not look
for one.

What it needs: on Windows the Microsoft Edge WebView2 Runtime, which Windows 11 includes; on Linux
glibc 2.35 or newer (Ubuntu 22.04, Debian 12, Fedora 36 or later) and a desktop with OpenGL (`libegl1`). On macOS it is
tested on version 15.

The app draws its whole window itself. Move it by its title bar; a double click there maximizes
it. There is no menu on a right click: copy and paste with the keyboard.

On Linux the page runs in Qt's browser. Its sandbox cannot start as root, nor where the system
limits user namespaces (Ubuntu 23.10 and later); there the app switches it off. The page shows only
the app's own content and loads nothing from a network.

### Export the configuration

**Export zip** saves the files of the project folder in one zip and leaves out hidden files,
logs and load reports. The files go in as they are saved on disk, so save your changes first. Look
into the zip before you send it to somebody: it holds whatever your files hold, SQL included.

### Connect an AI application

Open your project and choose **Connect AI**. It shows what to copy:

- **Claude Code:** a command like this one. Run it in the folder you work in,
  on Windows in PowerShell.

    ```bash
    claude mcp add --transport stdio handu-flow-<project> -- "<path of the app>" --mcp "<project folder>"
    ```

- **Claude Desktop and others:** a few lines of JSON for the application's MCP settings. In Claude
  Desktop: Settings, Developer, Edit Config. Restart it afterwards.

Each project gets a name of its own, so you can connect several. The application starts the app in
the background when it needs it; the window can be closed. On
Windows that is `handu-flow-configurator-console.exe`, in the same folder.

| Tool | What it does |
|---|---|
| `get_project` | Lists the files and what handu-flow's validation says |
| `get_reference` | Explains every setting of `config.ini` or of a feed |
| `read_file` | Reads `config.ini` or a feed file, with its version |
| `preview_change` | Checks a change and shows the exact lines. Saves nothing |
| `save_change` | Saves a previewed change |

It reaches `config.ini` and the feed files of that one folder, nothing else. A change is saved only
after a preview, only when the file is still the one that was read, and only when the validation
then finds no problem in the project, unless the application is told to save it all the same. The previous version
is kept like any other. Your AI application asks you before it uses a tool, depending on its
settings, and what it reads goes to that application.

### WSL and other folders

To edit a folder in WSL, choose it under `\\wsl.localhost\`. The app keeps the Linux
permissions of a saved file by running `chmod` in that distribution, and tells you when that
fails. Windows cannot follow Linux links there, so a project with links is shown as "Not
fully checked". The same goes for links that lead out of the folder, which the app never reads.

A folder that already holds other files, such as a new git repository, gets the project in
a subfolder `handuflow_dir`, because handu-flow accepts no other files beside a project's.

The app keeps the previous versions of saved files (`backups`, the last 20 of each) and the list of
recent folders (`recent.json`) in a folder of its own:

| System | Folder |
|---|---|
| Windows | `%LOCALAPPDATA%\handu-flow configurator` |
| macOS | `~/Library/Application Support/handu-flow configurator` |
| Linux | `~/.local/state/handu-flow-configurator` |

Backup names start with a number that counts up; the time after it is UTC. Backups are not
kept in the project, because handu-flow rejects names such as
`config.ini.bak` there. Uninstalling leaves them; delete the folder to remove them.

## Run it from source

From `configurator/`, with Python 3.13 or later:

```bash
pip install --no-deps .. && pip install "PyYAML>=6,<7" "pywebview>=6.2,<7"
pip install "pywebview[pyside6]>=6.2,<7"        # on Linux: Qt for the window
python -m handuflow_configurator [folder]
python -m handuflow_configurator --mcp <folder> # for an AI application, no window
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
| `browse.py`, `export.py` | The folders the app's own dialog shows; the zip |
| `mcp.py`, `connect.py` | The MCP server, and how an AI application starts it |
| `window.py`, `frame.py`, `ui/` | The window, moving and closing it, and the page |

The window is pywebview, with WebView2 on Windows, WebKit on macOS and Qt WebEngine on Linux.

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
folder under `\\wsl.localhost\` for the test of a project in WSL. `--window-test <file>` opens the
real window, checks it and closes it. Nothing tests the Windows installer, and nobody has tried
the app by hand on macOS.

## Build

PyInstaller builds only for the system it runs on. The workflow "Configurator (desktop app)" tests
the app on Windows, macOS and Linux, builds it on each, and opens the built app's window. It runs on
each push to `dev` that changes the app, the workflow or the parts of handu-flow the app contains,
and can be started from the Actions tab. By hand, with Python 3.14, from the repository root:

```bash
pip install -r configurator/packaging/requirements-build.txt
pip install --no-deps .
python configurator/packaging/build.py --work <temporary folder> --out configurator/dist
python configurator/packaging/check_app.py <temporary folder>/dist/handu-flow-configurator <another folder> examples/handuflow_dir
```

On macOS the app is in `<temporary folder>/dist/image` instead. The Linux app must be built on Debian or
Ubuntu, because the build records the licence of each system library it takes along.

`packaging/installer.iss` makes the installer with Inno Setup 6.

Licences of the packaged software: [THIRD_PARTY_NOTICES.txt](THIRD_PARTY_NOTICES.txt).

## Not in this version

Renaming and deleting feeds, forms for files with YAML anchors, aliases or tags (use the
text view), editing SQL files, and choosing light or dark mode (it follows the system).
