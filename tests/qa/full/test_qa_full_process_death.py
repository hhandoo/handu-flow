"""FULL_LOAD after a hard process death (driver and JVM killed, nothing cleaned up), in a
child process with its own warehouse and Derby metastore under tmp_path."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
from pathlib import Path
from typing import Any

from hf_qa_helpers import assert_same_rows

HERE = Path(__file__).resolve().parent
QA_DIR = HERE.parent
REPO = QA_DIR.parent.parent
CHILD = HERE / "hf_qa_full_child.py"
BUSINESS = ["id", "name", "amount"]
SAME_TABLE = BUSINESS + ["__x_row_hash", "__x_source_version"]


def _run_phase(root: Path, phase: str, expected_code: int) -> dict[str, Any]:
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(REPO / "src"), str(QA_DIR), str(HERE), env.get("PYTHONPATH", "")]
    )
    log_path = root / f"phase{phase}.log"
    with open(log_path, "w", encoding="utf-8") as log:
        process = subprocess.Popen(
            [sys.executable, str(CHILD), str(root), phase],
            cwd=root,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            code = process.wait(timeout=420)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            try:  # the JVM and Python workers of the child share its process group
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    tail = log_path.read_text(encoding="utf-8", errors="replace")[-4000:]
    assert code == expected_code, f"phase {phase} exited {code}, expected {expected_code}:\n{tail}"
    return json.loads((root / f"phase{phase}.json").read_text(encoding="utf-8"))


def test_hard_death_between_data_and_progress_commits_then_recovery(tmp_path: Path) -> None:
    """docs/load-types.md "If a run stops between steps 6 and 7, the next run reads the same
    change range again. Every load type is safe to re-run in that case"; "Re-runs":
    "FULL_LOAD: the overwrite produces the same table"; docs/ARCHITECTURE.md "a target is
    never left half-written".

    The driver and its JVM are killed (SIGKILL, os._exit) right after the target's data
    commit, before the progress commit. A new process sees the snapshot at V2 in the
    target while handuflow.sourceVersion is still V1; its re-run reloads V2 to the same
    business rows, row hashes and source versions and records V2; the next run is
    UNCHANGED and writes nothing. (A death after staging and before the target write is
    covered in-process by test_qa_full_failures.py.)
    """
    root = tmp_path / "child"
    root.mkdir()

    phase1 = _run_phase(root, "1", 17)
    assert phase1["initial_mode"] == "INITIAL"
    v1, v2 = phase1["v1"], phase1["v2"]
    assert v2 == v1 + 1

    phase2 = _run_phase(root, "2", 0)
    assert_same_rows(phase2["snapshot_v2"], phase2["target_rows"], BUSINESS, label="after death")
    assert {r["__x_source_version"] for r in phase2["target_rows"]} == {v2}
    assert phase2["props"]["handuflow.sourceVersion"] == str(v1)
    assert phase2["props"]["handuflow.loadType"] == "FULL_LOAD"
    assert len(phase2["target_ops"]) == len(phase1["target_ops_before"]) + 1
    assert phase2["rerun_mode"] == "RELOAD"
    assert phase2["rerun_source_version"] == v2
    assert_same_rows(phase2["target_rows"], phase2["rerun_rows"], SAME_TABLE, label="re-run")
    assert phase2["rerun_props"]["handuflow.sourceVersion"] == str(v2)
    assert phase2["again_mode"] == "UNCHANGED"
    assert phase2["version_after_again"] == phase2["version_after_rerun"]
    assert_same_rows(phase2["rerun_rows"], phase2["rows_after_again"], SAME_TABLE + ["__x_run_id"])
