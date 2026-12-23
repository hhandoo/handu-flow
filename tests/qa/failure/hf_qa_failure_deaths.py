"""Parent side of the child-process failure tests: run the children, one JVM at a time.

Each scenario set gets its own root (warehouse + Derby metastore). The parent waits for a
child's Spark JVM to exit (``pidfd_open`` + ``select``, no polling sleeps) before the next
child opens the same Derby directory, and kills any child still running at the end.
"""

from __future__ import annotations

import json
import os
import select
import signal
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from hf_qa_helpers import unique_tag

REPO = Path(__file__).resolve().parents[3]
CHILD_TIMEOUT_SECONDS = 420


def _wait_for_exit(pid: int, timeout: float) -> bool:
    """Wait until process ``pid`` has exited; False on timeout."""

    try:
        fd = os.pidfd_open(pid)
    except ProcessLookupError:
        return True
    try:
        ready, _, _ = select.select([fd], [], [], timeout)
        return bool(ready)
    finally:
        os.close(fd)


def _reap_jvm(pid_file: Path) -> None:
    """Make sure a child's JVM is gone before the next JVM opens the same Derby dir."""

    if not pid_file.exists():
        return
    pid = int(pid_file.read_text())
    if _wait_for_exit(pid, 60):
        return
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        return
    assert _wait_for_exit(pid, 60), f"JVM {pid} did not exit"


def run_child(root: Path, phase: str, *args: str) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    paths = [REPO / "src", REPO / "tests" / "qa", Path(__file__).resolve().parent]
    env["PYTHONPATH"] = os.pathsep.join([*map(str, paths), env.get("PYTHONPATH", "")])
    command = [
        sys.executable,
        "-c",
        "import hf_qa_failure_child as c; c.main()",
        phase,
        str(root),
        *args,
    ]
    name = "_".join([phase, *args])
    process = subprocess.Popen(
        command, cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    )
    try:
        out, err = process.communicate(timeout=CHILD_TIMEOUT_SECONDS)
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
        _reap_jvm(root / f"jvm_pid_{name}")
    (root / f"{name}.stdout.log").write_text(out or "")
    (root / f"{name}.stderr.log").write_text(err or "")
    return subprocess.CompletedProcess(command, process.returncode, out, err)


def run_scenarios(root: Path, load_types: Sequence[str], killed: Sequence[str]) -> dict[str, Any]:
    """prepare -> one hard-death child per ``killed`` load type -> rerun; the JSON reports."""

    (root / "tags.json").write_text(json.dumps({lt: unique_tag() for lt in load_types}))
    outcome: dict[str, Any] = {"root": root, "kills": {}}
    prepared = run_child(root, "prepare")
    assert prepared.returncode == 0 and "PREPARE-OK" in prepared.stdout, prepared.stderr[-6000:]
    outcome["prepare"] = json.loads((root / "prepare.json").read_text())
    for load_type in killed:
        child = run_child(root, "kill", load_type)
        outcome["kills"][load_type] = {
            "returncode": child.returncode,
            "stdout": child.stdout[-2000:],
            "stderr": child.stderr[-4000:],
            "before": json.loads((root / f"before_kill_{load_type}.json").read_text()),
            "marker": (root / f"kill_{load_type}.marker").read_text(),
        }
    rerun = run_child(root, "rerun")
    assert rerun.returncode == 0 and "RERUN-OK" in rerun.stdout, rerun.stderr[-6000:]
    outcome["rerun"] = json.loads((root / "rerun.json").read_text())
    return outcome


def assert_died_and_recovered(deaths: dict[str, Any], load_type: str) -> None:
    """The kill child died by SIGKILL in step 6; its run committed nothing; rerun == oracle."""

    from hf_qa_failure_child import KILL_RETURNED_EXIT_CODE

    kill = deaths["kills"][load_type]
    assert kill["marker"].startswith("kill:"), "the fault was armed in step 6"
    assert kill["returncode"] == -signal.SIGKILL, (kill["returncode"], kill["stderr"])
    assert "KILL-RETURNED" not in kill["stdout"] and kill["returncode"] != KILL_RETURNED_EXIT_CODE
    prepared = deaths["prepare"]["rigs"][load_type]
    entry = deaths["rerun"][load_type]
    assert kill["before"]["ops"] == prepared["after_initial"]["ops"]
    assert entry["before"]["ops"] == prepared["after_initial"]["ops"], (
        f"the dead run committed: {entry['before']['ops']}"
    )
    assert entry["before"]["source_version"] == str(prepared["initial_version"])
    assert entry["before"]["staging_exists"], "step 5 had completed before the death"
    assert entry["target_as_initial"] == "ok", entry["target_as_initial"]
    assert entry["retry"] == "ok", entry["retry"]
    assert entry["after"]["source_version"] == str(prepared["version"])
