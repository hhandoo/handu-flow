"""Check a built app as its users run it:

    python packaging/check_app.py <folder that holds the app> <temporary folder> <project>

Runs its self-test, talks to it as an AI application would, and opens its real window, on
Windows and macOS with the real mouse. The app is in ``dist/handu-flow-configurator`` of the
build's temporary folder, on macOS in ``dist/image``.

Away from a Linux desktop: ``xvfb-run -a packaging/with-desktop.sh python packaging/...``.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

NAME = "handu-flow-configurator"


def find(folder: Path) -> tuple[Path, Path]:
    """The app, and the program an AI application starts."""

    if sys.platform == "win32":
        return folder / f"{NAME}.exe", folder / f"{NAME}-console.exe"
    if sys.platform == "darwin":
        folder = folder / f"{NAME}.app" / "Contents" / "MacOS"
    return folder / NAME, folder / NAME


def report(app: Path, option: str, file: Path, *more: str) -> bool:
    file.unlink(missing_ok=True)
    try:
        code = subprocess.run([str(app), option, str(file), *more], timeout=150).returncode
    except subprocess.TimeoutExpired:
        code = -1
    print(f"{option}: exit code {code}")
    text = file.read_text(encoding="utf-8") if file.is_file() else "{}"
    print(text)
    return code == 0 and json.loads(text).get("ok") is True


def conversation(program: Path, project: Path) -> bool:
    messages = [
        {"id": 1, "method": "initialize", "params": {
            "protocolVersion": "2025-06-18", "capabilities": {},
            "clientInfo": {"name": "check", "version": "1"}}},
        {"method": "notifications/initialized"},
        {"id": 2, "method": "tools/list"},
        {"id": 3, "method": "tools/call", "params": {"name": "get_project", "arguments": {}}},
    ]  # fmt: skip
    text = "".join(json.dumps({"jsonrpc": "2.0", **message}) + "\n" for message in messages)
    done = subprocess.run(
        [str(program), "--mcp", str(project)],
        input=text.encode(), capture_output=True, timeout=90,
    )  # fmt: skip
    sys.stderr.write(done.stderr.decode(errors="replace"))
    answers = {a["id"]: a for a in map(json.loads, done.stdout.decode("utf-8").splitlines())}
    print(f"--mcp: exit code {done.returncode}, {len(answers)} answers")
    tools = [tool["name"] for tool in answers[2]["result"]["tools"]]
    print(tools)
    found = json.dumps(answers[3]["result"])
    return done.returncode == 0 and "save_change" in tools and "config.ini" in found


def main() -> int:
    folder, work, project = (Path(argument).resolve() for argument in sys.argv[1:4])
    work.mkdir(parents=True, exist_ok=True)
    os.environ["HANDUFLOW_CONFIGURATOR_HOME"] = str(work / "data")
    app, program = find(folder)
    results = {
        "self-test": report(app, "--self-test", work / "self-test.json"),
        "AI application": conversation(program, project),
        "window": report(app, "--window-test", work / "window.json", str(project)),
    }
    print(results)
    return 0 if all(results.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
