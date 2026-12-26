"""The run snapshot (QA defect C18): what PRE_LOAD checked is what the run loads.

Contract:
- README.md "Data quality checks": "A failed PRE_LOAD check stops the run before any
  load."
- docs/load-types.md / design artifacts/enterprise-qa/designs/
  C30_LEASE_AND_C18_PINNING_DESIGN.md section 7: before PRE_LOAD the run pins one
  version V of each source; the PRE_LOAD checks and the load both read V. A commit to the
  source after the pin waits for the next run. A custom_check's SQL reads the latest
  version, so the run checks that the feed's table is at V before and after the SQL; a
  table that keeps moving makes the check fail with HF-DATA-QUALITY-017
  SOURCE_CHANGED_DURING_CHECK after the retries, and nothing is loaded.

The test in test_qa_dq_orchestrator.py covers FULL_LOAD and APPEND_LOAD (the run must
not succeed with unchecked rows); the variants here pin the exact expected outcome for
INCREMENTAL_CDC and SCD_TYPE_2, and the custom_check sandwich. Expected rows come from
the source read with Delta time travel.
"""

from __future__ import annotations

import re
import threading
import time
import uuid
from pathlib import Path
from typing import Any

import pytest
from hf_qa_dq_support import DQProject, DQSpy, check, group, table_exists
from hf_qa_helpers import (
    World,
    assert_same_rows,
    feed_yaml,
    latest_version,
    snapshot,
    table_property,
    table_rows,
)

from handuflow.data_flow_manager.load_manager import LoadManager
from handuflow.orchestrator.run_result import RunStage

SCHEMA = "id INT, name STRING, amount INT"
BUSINESS = ["id", "name", "amount"]
CODE = re.compile(r"HF-[A-Z]+(?:-[A-Z]+)*-\d{3}")


def _feed(world: World, load_type: str, groups: list[dict]) -> dict:
    return feed_yaml(
        "snap", load_type, (world.source_db, "src"), (world.target_db, "tgt"), checks=groups
    )


def _current(load_type: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [r for r in rows if r["__x_is_current"]] if load_type == "SCD_TYPE_2" else rows


def _codes(error: BaseException | None, result: Any) -> set[str]:
    found: set[str] = set()
    seen: list[BaseException] = []
    while error is not None and error not in seen:
        seen.append(error)
        code = getattr(error, "code", None)
        if isinstance(code, str):
            found.add(code)
        found.update(CODE.findall(str(error)))
        error = error.__cause__ or error.__context__
    if result is not None:
        found.update(CODE.findall(repr(result)))
    return found


def _state(world: World, table: str) -> Any:
    spark = world.spark
    if not table_exists(spark, table):
        return None
    # Lease commits (acquire/release, userMetadata "handuflow:lease:...") change no row;
    # every run writes them, also one that stops at PRE_LOAD. Every other commit counts.
    return {
        "history": [
            (r["version"], r["operation"])
            for r in spark.sql(f"DESCRIBE HISTORY {table}").collect()
            if not str(r["userMetadata"] or "").startswith("handuflow:lease:")
        ],
        "rows": sorted(map(repr, table_rows(spark, table))),
        "properties": sorted(
            (r["key"], r["value"]) for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
        ),
    }


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_a_commit_after_the_pre_load_checks_waits_for_the_next_run(
    load_type: str,
    world: World,
    project: DQProject,
    dq_spy: DQSpy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A writer commits a row with a NULL name between PRE_LOAD (whose null_check on
    name passed on V0) and the load stage. The run loads exactly V0: the target is the
    source at V0, progress is V0, the late row is absent. The next run's PRE_LOAD check
    sees the late row and fails, so it is never loaded unchecked.
    """

    world.create_source(SCHEMA, [(1, "a", 1), (2, "b", 2), (3, "c", 3)])
    project.add_feed(
        "f.yml", _feed(world, load_type, [group("names", "name", [check("null_check")])])
    )
    v0 = latest_version(world.spark, world.src())
    original = LoadManager.dispatch_load
    late: list[int] = []

    def dispatch_after_a_concurrent_commit(self: LoadManager) -> Any:
        if not late:
            world.insert(SCHEMA, [(4, None, 4)])
            late.append(latest_version(world.spark, world.src()))
        return original(self)

    monkeypatch.setattr(LoadManager, "dispatch_load", dispatch_after_a_concurrent_commit)
    result = project.run(world.spark)

    assert late == [v0 + 1]
    assert (result.success, result.stage) == (True, RunStage.COMPLETED), result
    rows = table_rows(world.spark, world.tgt())
    assert_same_rows(snapshot(world.spark, world.src(), v0), _current(load_type, rows), BUSINESS)
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(v0)
    assert not [r for r in rows if r["id"] == 4], "the late row was loaded unchecked"

    before = _state(world, world.tgt())
    second = project.run(world.spark)
    assert (second.success, second.stage) == (False, RunStage.PRE_LOAD_CHECKS), second
    assert _state(world, world.tgt()) == before, "the failed PRE_LOAD run changed the target"


def _gating_udf(spark: Any, gate_dir: Path) -> None:
    """Register ``qa_gate(x)``: a Python UDF that, for the row with x = 1, asks the
    driver (through files in ``gate_dir``: Python UDFs run in worker processes) to
    commit to the source, waits until that commit is done, and returns true.

    Only one row waits: the session has two task slots, and the commit needs one. With
    both rows waiting, every attempt lasted until the UDF's own 120 second limit."""

    directory = str(gate_dir)

    def qa_gate(value: Any) -> bool:
        import os
        import time as _time
        import uuid as _uuid

        if value != 1:
            return True
        token = _uuid.uuid4().hex
        open(os.path.join(directory, f"req-{token}"), "w").close()
        deadline = _time.monotonic() + 120
        while not os.path.exists(os.path.join(directory, f"ack-{token}")):
            if _time.monotonic() > deadline:
                break
            _time.sleep(0.05)
        return True

    spark.udf.register("qa_gate", qa_gate, "boolean")


def test_a_source_that_moves_while_a_custom_check_runs_fails_with_source_changed(
    world: World, project: DQProject, tmp_path: Path
) -> None:
    """custom_check version sandwich (design 7.3). The custom_check's
    sql_query_full_dataset calls ``qa_gate``, a Python UDF that makes a writer commit
    one valid row to the feed's source table while the query runs, on every attempt.
    The check's SQL therefore never reads the pinned version: after the retries the
    run must fail with HF-DATA-QUALITY-017 and load nothing (no target table).

    Without the guard the check passes (every committed row is valid) and the run
    succeeds having checked a version it did not load.
    """

    world.create_source(SCHEMA, [(1, "a", 1), (2, "b", 2)])
    src = world.src()
    gate_dir = tmp_path / "gate"
    gate_dir.mkdir()
    _gating_udf(world.spark, gate_dir)
    full = f"SELECT * FROM {src} WHERE qa_gate(id)"
    fail = f"SELECT * FROM {src} WHERE amount < 0"
    project.add_feed(
        "f.yml",
        _feed(
            world,
            "FULL_LOAD",
            [
                group(
                    "sandwich",
                    "amount",
                    [
                        check(
                            "custom_check",
                            sql_query_full_dataset=full,
                            sql_query_fail_dataset=fail,
                        )
                    ],
                )
            ],
        ),
    )

    stop = threading.Event()
    committed: list[int] = []
    errors: list[BaseException] = []

    def writer() -> None:
        next_id = 100
        while not stop.is_set():
            pending = sorted(gate_dir.glob("req-*"))
            if not pending:
                time.sleep(0.05)
                continue
            try:
                world.insert(SCHEMA, [(next_id, f"late_{uuid.uuid4().hex[:6]}", 5)])
            except BaseException as error:  # noqa: BLE001 - reported by the test
                errors.append(error)
                return
            committed.append(latest_version(world.spark, src))
            next_id += 1
            for request in pending:
                (gate_dir / request.name.replace("req-", "ack-")).touch()
                request.unlink()

    thread = threading.Thread(target=writer, name="qa-writer", daemon=True)
    thread.start()
    error: BaseException | None = None
    result: Any = None
    try:
        result = project.run(world.spark)
    except Exception as raised:  # noqa: BLE001 - the test inspects it
        error = raised
    finally:
        stop.set()
        thread.join(60)
        world.spark.sql("DROP TEMPORARY FUNCTION IF EXISTS qa_gate")

    assert not errors, errors
    assert committed, "QA setup: the gated custom_check never ran"
    assert not (result is not None and result.success), result
    assert "HF-DATA-QUALITY-017" in _codes(error, result), (result, repr(error))
    assert not table_exists(world.spark, world.tgt()), "a target was written"
