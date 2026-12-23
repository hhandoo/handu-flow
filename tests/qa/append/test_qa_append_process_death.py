"""APPEND_LOAD survives a hard process death between the target append and progress.

docs/load-types.md, "The standard load sequence": "If a run stops between steps 6 and 7,
the next run reads the same change range again. Every load type is safe to re-run in that
case"; "Re-runs": "APPEND_LOAD: target rows with __x_source_version > L show that the
range was already appended, so nothing is appended again."

A child ``python -c`` process with its own warehouse and Derby metastore under tmp_path
runs the load and calls ``os._exit`` inside ``_record_progress``; its whole process group
(the Spark JVM included) is then killed. A second child re-runs the feed and reports.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

from hf_qa_append_child import CRASH_EXIT_CODE

HERE = Path(__file__).resolve().parent
QA = HERE.parent
REPO = QA.parent.parent
CHILD_TIMEOUT = 600


def _jvm_gone(pid_file: Path, timeout: float = 120.0) -> None:
    """Kill the child's JVM if it outlived the child, and wait until it has exited."""

    if not pid_file.exists():
        return
    pid = int(pid_file.read_text(encoding="utf-8"))
    deadline = time.monotonic() + timeout
    killed = False
    while Path(f"/proc/{pid}").exists():
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
        if ") Z " in stat:  # zombie: already dead, waiting to be reaped
            return
        if not killed:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                return
            killed = True
        if time.monotonic() > deadline:
            raise AssertionError(f"JVM {pid} did not exit")
        time.sleep(0.2)  # polling for process exit, not synchronising test steps


def _run_child(mode: str, root: Path, tag: str) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(REPO / "src"), str(QA), str(HERE), env.get("PYTHONPATH", "")]
    )
    code = f"import hf_qa_append_child as c; c.main({mode!r}, {str(root)!r}, {tag!r})"
    process = subprocess.Popen(
        [sys.executable, "-c", code],
        cwd=str(root),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    try:
        output, _ = process.communicate(timeout=CHILD_TIMEOUT)
    finally:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        if process.poll() is None:
            process.wait(timeout=60)
        _jvm_gone(root / f"{mode}.jvm_pid")
    return subprocess.CompletedProcess(process.args, process.returncode, output, None)


def _key(row: dict) -> tuple:
    return (row["id"], row["name"], row["__x_source_version"])


def test_process_death_after_append_before_progress_then_rerun(tmp_path: Path) -> None:
    """Hard kill after the append commit: the re-run appends nothing and records V.

    docs/load-types.md (module docstring): no duplicate and no lost row after the re-run;
    handuflow.sourceVersion = V; the re-run adds no data commit.
    """

    root = tmp_path / "child"
    root.mkdir()
    tag = "death"

    crash = _run_child("crash", root, tag)
    assert crash.returncode == CRASH_EXIT_CODE, crash.stdout[-3000:]

    rerun = _run_child("rerun", root, tag)
    assert rerun.returncode == 0, rerun.stdout[-3000:]
    seen = json.loads((root / "rerun.json").read_text(encoding="utf-8"))

    expected = Counter(_key(r) for r in seen["expected"])
    assert sum(expected.values()) == 5
    # The killed attempt committed its append but not its progress.
    assert Counter(_key(r) for r in seen["before_rows"]) == expected
    assert seen["before_props"]["handuflow.sourceVersion"] == str(seen["base"])
    assert seen["before_ops"][-1] == "WRITE"

    assert seen["result"]["success"] is True
    assert seen["result"]["source_version"] == seen["version"]
    assert (seen["result"]["records_inserted"], seen["result"]["records_written"]) == (0, 0)
    assert Counter(_key(r) for r in seen["after_rows"]) == expected
    assert {r["__x_run_id"] for r in seen["after_rows"]} == {"run-0", "run-crash"}
    assert seen["after_props"]["handuflow.sourceVersion"] == str(seen["version"])
    new_ops = seen["after_ops"][len(seen["before_ops"]) :]
    assert new_ops == ["SET TBLPROPERTIES", "VACUUM START", "VACUUM END"], new_ops
