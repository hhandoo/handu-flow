"""How an AI application starts this app as its MCP server."""

from __future__ import annotations

import hashlib
import json
import re
import shlex
import sys
from pathlib import Path

# Windows: a program without a console window has no standard input and output.
CONSOLE_PROGRAM = "handu-flow-configurator-console.exe"


def server_command(folder: Path) -> tuple[list[str], dict[str, str]]:
    """The command line of the server for ``folder``, and the variables it needs."""

    if getattr(sys, "frozen", False):
        program = Path(sys.executable)
        if sys.platform == "win32":
            program = program.with_name(CONSOLE_PROGRAM)
        return [str(program), "--mcp", str(folder)], {}
    source = Path(__file__).resolve().parents[1]
    return (
        [sys.executable, "-m", "handuflow_configurator", "--mcp", str(folder)],
        {"PYTHONPATH": str(source)},
    )


def server_name(folder: Path) -> str:
    """One name for each project: an application knows its servers by name, and each of ours
    edits one folder. A development and a production copy must not be mistaken."""

    plain = re.sub(r"[^A-Za-z0-9_-]+", "-", folder.name).strip("-")[:20] or "project"
    return f"handu-flow-{plain}-{hashlib.sha256(str(folder).encode()).hexdigest()[:6]}"


def powershell(parts: list[str]) -> str:
    """The parts as one line for PowerShell, where nothing inside '...' has a meaning."""

    return " ".join(
        part
        # A bare -- would not reach a program that is itself a PowerShell script.
        if re.fullmatch(r"[A-Za-z0-9_-]*[A-Za-z0-9_][A-Za-z0-9_-]*", part)
        else "'" + re.sub("(['\u2018\u2019\u201a\u201b])", r"\1\1", part) + "'"
        for part in parts
    )


def connection(folder: Path) -> dict[str, str | None]:
    """What the user copies: a command for Claude Code, and JSON for other applications."""

    command, variables = server_command(folder)
    server: dict[str, object] = {"command": command[0], "args": command[1:]}
    if variables:
        server["env"] = variables
    parts = ["claude", "mcp", "add"]
    for key, value in variables.items():
        parts += ["--env", f"{key}={value}"]
    # --transport also ends the list of variables, which would swallow the name.
    name = server_name(folder)
    parts += ["--transport", "stdio", name, "--", *command]
    line = powershell(parts) if sys.platform == "win32" else shlex.join(parts)
    return {
        "command": line,
        "shell": "PowerShell" if sys.platform == "win32" else "a terminal",
        "json": json.dumps({"mcpServers": {name: server}}, indent=2, ensure_ascii=False),
        "note": _place_note(command[0]),
    }


def _place_note(program: str) -> str | None:
    """macOS runs a downloaded app from a changing place until it is moved."""

    if "/AppTranslocation/" in program or program.startswith("/Volumes/"):
        return (
            "Move this app to the Applications folder first and open it there. Its place now is "
            "temporary, so the lines below would stop working."
        )
    return None
