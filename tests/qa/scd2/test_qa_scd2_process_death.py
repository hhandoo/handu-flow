"""SCD_TYPE_2 after a hard death of the driver process between the MERGE and progress.

The crash is a real process death (``os._exit`` in a child Python process with its own
JVM, warehouse and Derby metastore under tmp_path); a second child process re-opens the
same warehouse, inspects the target the dead run left and runs the load again. The two
children never run at the same time.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from hf_qa_helpers import unique_tag
from hf_qa_scd2_oracle import (
    IS_CURRENT,
    LOAD_TYPE_COLUMN,
    ROW_HASH,
    RUN_ID,
    SCD_COLUMNS,
    VALID_FROM,
    Scd2Model,
    multiset_diff,
    scd2_violations,
)

CHILD = Path(__file__).resolve().parent / "hf_qa_scd2_child.py"
MARK = "HFQA-CHILD "
CHILD_TIMEOUT_SECONDS = 420


def _kill_group(pgid: int) -> None:
    """Kill the child's process group (its JVM included) and wait until it is gone."""

    try:
        os.killpg(pgid, signal.SIGKILL)
    except ProcessLookupError:
        return
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            os.killpg(pgid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.05)  # process clean-up only, not test synchronisation


def _run_child(phase: str, root: Path, tag: str) -> tuple[int, dict[str, Any] | None, str]:
    process = subprocess.Popen(
        [sys.executable, str(CHILD), phase, str(root), tag],
        cwd=root,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    try:
        output, _ = process.communicate(timeout=CHILD_TIMEOUT_SECONDS)
    finally:
        _kill_group(process.pid)
    payload = None
    for line in output.splitlines():
        if line.startswith(MARK):
            payload = json.loads(line[len(MARK) :])
    return process.returncode, payload, output[-4000:]


def _decode(row: dict[str, Any]) -> dict[str, Any]:
    return {
        k: dt.datetime.fromisoformat(v["__ts__"]) if isinstance(v, dict) and "__ts__" in v else v
        for k, v in row.items()
    }


def test_driver_death_after_the_merge_commit_then_rerun(tmp_path: Path) -> None:
    """docs/load-types.md "The standard load sequence": "If a run stops between steps 6
    and 7, the next run reads the same change range again. Every load type is safe to
    re-run in that case"; "Re-runs" > SCD_TYPE_2: "upserts with the same hash as the
    current row do nothing, and deletes of keys without a current row do nothing";
    "LoadResult": the counts are what the target commit did.

    Child 1 dies (os._exit) after the MERGE of load 2 committed. Child 2 sees the MERGE
    durable and sourceVersion still at L, re-runs: no new history (all columns of every
    row unchanged), sourceVersion = V, counts 0, records_read = change feed rows of
    L+1..V, SCD2 invariants hold and the current rows equal the snapshot at V.
    """

    root = tmp_path / "death"
    root.mkdir()
    tag = unique_tag()
    code, crash, output = _run_child("crash", root, tag)
    assert code == 17 and crash is not None, f"crash child exit {code}:\n{output}"
    code, rerun, output = _run_child("rerun", root, tag)
    assert code == 0 and rerun is not None, f"rerun child exit {code}:\n{output}"

    before = [_decode(r) for r in rerun["before"]["rows"]]
    after = [_decode(r) for r in rerun["after"]["rows"]]
    data_ops = [op for _, op in rerun["before"]["history"] if not op.startswith("VACUUM")]
    assert data_ops == ["CREATE TABLE AS SELECT", "MERGE"], rerun["before"]["history"]
    assert rerun["before"]["source_version_property"] == str(crash["v0"])

    load_times = {r[RUN_ID]: r[VALID_FROM] for r in before}
    model = Scd2Model(["id"])
    model.apply(crash["snapshot_v0"], ["id", "name"], load_times["run-1"], "run-1")
    model.apply(crash["snapshot_v1"], ["id", "name"], load_times["run-2"], "run-2")
    columns = ["id", "name", *SCD_COLUMNS, RUN_ID, ROW_HASH, LOAD_TYPE_COLUMN]
    assert multiset_diff(model.expected_rows(), before, columns) is None, "dead run's MERGE"

    assert multiset_diff(before, after, list(before[0])) is None, "the re-run changed history"
    assert rerun["after"]["source_version_property"] == str(crash["v1"])
    result = rerun["result"]
    assert (result["load_mode"], result["source_version"]) == ("INCREMENTAL", crash["v1"])
    assert result["counts"] == [0, 0, 0, 0], result
    assert result["records_read"] == rerun["change_feed_rows"]
    assert not scd2_violations(after, ["id"])
    current = sorted((r["id"], r["name"]) for r in after if r[IS_CURRENT])
    assert current == sorted((r["id"], r["name"]) for r in rerun["snapshot_v"])
