"""INCREMENTAL_CDC after a hard process death between the MERGE commit and step 7.

docs/load-types.md, "The standard load sequence": "If a run stops between steps 6 and 7,
the next run reads the same change range again. Every load type is safe to re-run in
that case" and "Re-runs": "INCREMENTAL_CDC: upserts with the same hash do nothing, and
deletes of missing keys do nothing."

A child ``python -c`` process (own Spark JVM, warehouse and Derby metastore under
tmp_path) loads, changes the source, and dies inside ``_record_progress``: it SIGKILLs
its JVM and calls ``os._exit``. Only after that JVM is gone does a second child re-run
the load, check it with the oracle, commit more changes and load again.
"""

from __future__ import annotations

import json
import os
import select
import signal
import subprocess
import sys
from pathlib import Path

from hf_qa_cdc_child import CRASH_EXIT_CODE
from hf_qa_helpers import unique_tag

REPO = Path(__file__).resolve().parents[3]
CHILD_TIMEOUT_SECONDS = 420


def _wait_for_exit(pid: int, timeout: float) -> bool:
    """Wait (without polling sleeps) until process ``pid`` has exited; False on timeout."""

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
    """Make sure a child's Spark JVM is gone before another JVM opens the same Derby dir."""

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


def _run_child(phase: str, root: Path, tag: str) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    paths = [REPO / "src", REPO / "tests" / "qa", REPO / "tests" / "qa" / "cdc"]
    env["PYTHONPATH"] = os.pathsep.join([*map(str, paths), env.get("PYTHONPATH", "")])
    command = [sys.executable, "-c", "import hf_qa_cdc_child as c; c.main()", phase, str(root), tag]
    process = subprocess.Popen(
        command,
        cwd=root,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        out, err = process.communicate(timeout=CHILD_TIMEOUT_SECONDS)
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
        _reap_jvm(root / f"jvm_pid_{phase}")
    (root / f"{phase}.stdout.log").write_text(out or "")
    (root / f"{phase}.stderr.log").write_text(err or "")
    return subprocess.CompletedProcess(command, process.returncode, out, err)


def test_hard_death_after_the_merge_commit_then_rerun_in_a_new_process(tmp_path: Path) -> None:
    """docs/load-types.md, "Re-runs" (quoted in the module docstring), with a real process
    death. Before the re-run the target already holds the MERGE of the interrupted run
    while handuflow.sourceVersion still says L. The re-run in a new process changes no
    row (0/0/0) and leaves target == source at V; a further load after more commits
    (that undo part of the interrupted range) also leaves target == source at V.
    """

    root = tmp_path / "child"
    root.mkdir()
    tag = unique_tag()

    crashed = _run_child("crash", root, tag)
    assert crashed.returncode == CRASH_EXIT_CODE, crashed.stderr[-4000:]
    last = json.loads((root / "crash_state.json").read_text())["last"]

    rerun = _run_child("rerun", root, tag)
    assert rerun.returncode == 0 and "RERUN-OK" in rerun.stdout, rerun.stderr[-6000:]
    report = json.loads((root / "rerun_report.json").read_text())

    assert report["property_before"] == str(last)
    assert report["ops_before"][-1] == "MERGE", report["ops_before"]
    assert report["target_before"] == report["source_at_v"]
    assert report["rerun"] == [0, 0, 0]
    assert report["second"] == [1, 1, 1]
    assert report["target_after"] == report["source_after"]
