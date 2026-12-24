"""Atomicity of a run under hard process death: per feed, not per wave, not per run.

The driver and its JVM are killed (SIGKILL + os._exit) in the middle of a parallel wave,
in a child process with its own warehouse and Derby metastore under tmp_path; a second
child process (started only after the first one is gone) inspects what survived and runs
the project again.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
from pathlib import Path
from typing import Any

from hf_qa_concurrency_harness import record_evidence
from hf_qa_helpers import assert_same_rows

HERE = Path(__file__).resolve().parent
QA_DIR = HERE.parent
REPO = QA_DIR.parent.parent
CHILD = HERE / "hf_qa_concurrency_child.py"
BUSINESS = ["id", "name", "amount"]


def _run_phase(root: Path, phase: str, expected_code: int) -> dict[str, Any]:
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(REPO / "src"), str(QA_DIR), str(HERE), env.get("PYTHONPATH", "")]
    )
    log_path = root / f"{phase}.log"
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
            code = process.wait(timeout=480)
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
    return json.loads((root / f"{phase}.json").read_text(encoding="utf-8"))


def test_a_driver_killed_mid_wave_leaves_only_whole_feeds_committed_then_recovers(
    tmp_path: Path,
) -> None:
    """docs/ARCHITECTURE.md "Concurrency and consistency": "Each feed's target is written
    in a single Delta commit, so a target is never left half-written. There is **no**
    atomicity across tables: if a wave fails, feeds that already committed stay
    committed." docs/load-types.md "If a run stops between steps 6 and 7, the next run
    reads the same change range again"; step 4 "L == V: the source is unchanged. Nothing
    is written"; INCREMENTAL_CDC "After every load, the target's business columns hold
    exactly the source snapshot at V".

    The second run dies while wave 0 is in flight: A (FULL_LOAD) has committed, B
    (INCREMENTAL_CDC, same wave) is just before its MERGE, C (wave 1, depends on A) has
    not started. Survived state: t_a holds the NEW source snapshot and progress; t_b is
    exactly as after the first run (no new commit; data and sourceVersion old); t_c is
    exactly as after the first run although its upstream t_a moved on - the run's
    targets are mutually inconsistent, which is the documented per-feed atomicity. The
    recovery run succeeds: A is UNCHANGED (no commit), B loads the pending range, C
    reloads A's new output; every target then equals the oracle.
    """

    root = tmp_path / "death"
    root.mkdir()
    died = _run_phase(root, "die", 17)
    assert died["died_in"] == "B._load_target, before the MERGE, after A returned", died["died_in"]
    seen = _run_phase(root, "inspect", 0)
    survived, after = seen["survived"], seen["after_recovery"]
    first = died["after_first"]
    v1, v2 = died["versions_first"], died["versions_second"]
    src = died["source_rows"]

    # A committed in the dying run: new data, new progress, carried the dying run's id.
    t_a = survived["t_a"]
    assert_same_rows(src[f"s1@{v2['s1']}"], t_a["rows"], BUSINESS, label="t_a after death")
    assert t_a["sourceVersion"] == str(v2["s1"])
    assert died["first_run_id"] not in {r["__x_run_id"] for r in t_a["rows"]}
    assert t_a["history"][-1][0] == died["t_a_version_at_death"]
    assert len(t_a["history"]) > len(first["t_a"]["history"])
    # B (same wave) did not commit anything: data, progress and history as after run 1.
    t_b = survived["t_b"]
    assert t_b["history"] == first["t_b"]["history"]
    assert t_b["sourceVersion"] == str(v1["s2"])
    assert_same_rows(src[f"s2@{v1['s2']}"], t_b["rows"], BUSINESS, label="t_b after death")
    # C (later wave) never ran: identical to after run 1, now stale against t_a.
    t_c = survived["t_c"]
    assert t_c["history"] == first["t_c"]["history"]
    assert t_c["rows"] == first["t_c"]["rows"]
    assert t_c["sourceVersion"] == str(died["t_a_version_after_first"])

    # The dead run's leases stop the next run, which changes nothing (docs/load-types.md
    # "Overlapping runs"), until they are broken.
    assert seen["refused"] == {"success": False, "error_code": "HF-LOAD-023", "changed": False}

    # Recovery run.
    assert seen["recovery"]["success"], seen["recovery"]
    assert after["t_a"]["history"] == t_a["history"], "A should be UNCHANGED (no new commit)"
    assert_same_rows(src[f"s2@{v2['s2']}"], after["t_b"]["rows"], BUSINESS, label="t_b recovered")
    assert after["t_b"]["sourceVersion"] == str(v2["s2"])
    assert_same_rows(src[f"s1@{v2['s1']}"], after["t_c"]["rows"], BUSINESS, label="t_c recovered")
    # C records the version of t_a it read. That is A's last data commit or a later lease
    # commit (breaking the lease and the recovery run add some): the unchanged history above
    # proves that every later version is a lease commit that changes nothing.
    read = int(after["t_c"]["sourceVersion"])
    assert t_a["history"][-1][0] <= read <= after["t_a"]["latest"]
    record_evidence(
        "process_death_atomicity",
        {
            "died_in": died["died_in"],
            "t_a_history_after_death": t_a["history"],
            "t_b_history_after_death": t_b["history"],
            "t_c_history_after_death": t_c["history"],
            "staging_tables_after_death": seen["staging_tables_after_death"],
            "recovery": seen["recovery"],
            "guarantee": "per feed: A committed, B (same wave) and C (next wave) did not",
        },
    )
