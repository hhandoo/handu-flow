"""Overlapping runs of the SAME project (one feed), with exact, forced interleavings.

An overlap happens whenever a scheduler (README "Schedule a run (Airflow, cron,
Databricks job)") starts a run while the previous run of the project is still going, or
a retry fires while the first attempt is alive. Nothing in the docs says overlapping
runs are unsupported, and handu-flow has no run lock.

The two runs are two threads calling Orchestrator(spark, same_directory).run() on the
same SparkSession. A threading.Barrier / threading.Event placed by monkeypatch at one
lifecycle point fixes the interleaving, so the outcome is deterministic.

Expected results come from the source read with Delta time travel.
"""

from __future__ import annotations

import random
import threading
import time
from collections import Counter
from pathlib import Path

import pytest
from hf_qa_concurrency_harness import (
    COLUMNS,
    WAIT_SECONDS,
    Outcome,
    Source,
    record_evidence,
    run_in_threads,
    run_project,
    wait,
)
from hf_qa_helpers import (
    World,
    assert_same_rows,
    close_logger,
    feed_yaml,
    history_operations,
    row_key,
    snapshot,
    table_property,
    table_rows,
)
from hf_qa_lease_support import LeaseProject

from handuflow.data_flow_manager.load_strategy.append_load import AppendLoadStrategy
from handuflow.data_flow_manager.load_strategy.base import LoadStrategy
from handuflow.data_flow_manager.load_strategy.incremental import IncrementalLoadStrategy

TRIALS = 5


def _one_feed_project(
    world: World, tmp_path: Path, load_type: str, lease: dict[str, str] | None = None
) -> LeaseProject:
    project = LeaseProject(tmp_path / "project", staging_db=world.staging_db, lease=lease)
    project.add_feed(
        "feed.yml",
        feed_yaml("feed", load_type, (world.source_db, "s"), (world.target_db, "t")),
    )
    return project


@pytest.mark.parametrize("leased", [True, False], ids=["lease", "no_lease"])
def test_overlapping_append_load_runs_do_not_append_a_range_twice(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, leased: bool
) -> None:
    """Regression for QA defect C30 (fixed).

    docs/load-types.md "APPEND_LOAD": the target holds "Every row ever added to the
    source"; "Before appending, the load checks whether the target already holds rows
    with __x_source_version greater than L. If it does, an earlier attempt already
    appended this range, so the load only records handuflow.sourceVersion and appends
    nothing." "Re-runs": "none of the load types duplicates or loses data".

    Invariant, not stated in docs for overlapping runs: on an append-only source the
    rows a trial adds to the target equal, as a multiset, the rows the source gained in
    that trial (snapshot at the new V minus snapshot at the previous V, by time
    travel): every inserted row exactly once. A run that cannot guarantee it must fail
    instead of reporting success.

    Interleaving, repeated in 5 trials: the first run to pass the __x_source_version
    check (right after AppendLoadStrategy._start_version) holds there until the other
    run has either passed the same check or finished. With the lease (the default, design
    C30) the other run must be refused at its start with HF-LOAD-023 TARGET_LEASE_HELD.
    With ``[LOAD_LEASE] enabled = false`` both must pass the check before either appends;
    the second then waits until the first run's load has finished and continues, and the
    guards without a lease must keep the range from being appended twice. The data
    oracle below is the same for both. Every trial's result is recorded; the assertion is made once over all trials.
    """

    spark = world.spark
    source = Source(world, "s", random.Random(30), append_only=True).create(rows=8)
    lease = None if leased else {"enabled": "false"}
    project = _one_feed_project(world, tmp_path, "APPEND_LOAD", lease)
    first = run_project(spark, project)
    assert first.success, (first.result, repr(first.error))

    sync: dict = {}
    original_start = AppendLoadStrategy._start_version
    original_execute = IncrementalLoadStrategy.execute

    def start_version(self, context):  # noqa: ANN001, ANN202 - strategy method
        start = original_start(self, context)
        with sync["lock"]:
            role = "second" if sync["roles"] else "first"
            sync["roles"][threading.current_thread().name] = role
        if role == "first":
            # Hold until the other run passed this check too, or ended without it.
            deadline = time.monotonic() + WAIT_SECONDS
            while not (
                len(sync["roles"]) == 2 or sync["ended"] - {threading.current_thread().name}
            ):
                if time.monotonic() > deadline:
                    raise TimeoutError("QA harness: timed out waiting for the other run")
                time.sleep(0.05)
        else:
            wait(sync["first_done"], "the first run's append")
        return start

    def execute(self):  # noqa: ANN001, ANN202 - strategy method
        try:
            return original_execute(self)
        finally:
            if sync["roles"].get(threading.current_thread().name) == "first":
                sync["first_done"].set()

    monkeypatch.setattr(AppendLoadStrategy, "_start_version", start_version)
    monkeypatch.setattr(IncrementalLoadStrategy, "execute", execute)
    project.write()

    trials = []
    for trial in range(TRIALS):
        previous = source.version()
        source.insert(10)
        v = source.version()
        sync.update(lock=threading.Lock(), first_done=threading.Event(), roles={}, ended=set())

        def run(name: str) -> Outcome:
            try:
                return run_project(spark, project, close=False, write=False)
            finally:
                sync["ended"].add(threading.current_thread().name)

        outcomes = run_in_threads([(name, lambda name=name: run(name)) for name in ("R1", "R2")])
        close_logger(project.system_name)
        gained = Counter(row_key(r, COLUMNS) for r in snapshot(spark, source.table, v)) - Counter(
            row_key(r, COLUMNS) for r in snapshot(spark, source.table, previous)
        )
        added = Counter(
            row_key(r, COLUMNS)
            for r in table_rows(spark, world.tgt("t"), where=f"__x_source_version > {previous}")
        )
        trials.append(
            {
                "trial": trial,
                "roles": dict(sync["roles"]),
                "both_runs_reported_success": all(o.success for o in outcomes.values()),
                "errors": {n: repr(o.error) for n, o in outcomes.items() if o.error},
                "source_gained": sum(gained.values()),
                "target_added": sum(added.values()),
                "duplicated": sum((added - gained).values()),
                "missing": sum((gained - added).values()),
                "recorded_source_version": table_property(
                    spark, world.tgt("t"), "handuflow.sourceVersion"
                ),
                "v": v,
            }
        )
        roles = sorted(sync["roles"].values())
        refused = [
            n
            for n, o in outcomes.items()
            if o.result is not None and o.result.error_code == "HF-LOAD-023"
        ]
        expected = (["first"], 1) if leased else (["first", "second"], 0)
        assert (roles, len(refused)) == expected, (
            sync["roles"],
            {n: (o.result, repr(o.error)) for n, o in outcomes.items()},
        )
        assert any(o.success for o in outcomes.values()), outcomes
    monkeypatch.undo()
    record_evidence(
        "overlap_append" if leased else "overlap_append_no_lease",
        {"trials": trials, "target_history": history_operations(spark, world.tgt("t"))},
    )
    wrong = [t for t in trials if t["duplicated"] or t["missing"]]
    assert not wrong, (
        f"{len(wrong)} of {TRIALS} overlapping APPEND_LOAD trials appended a range twice "
        f"(or lost rows) while both runs reported success: {wrong}"
    )


def test_overlapping_cdc_runs_sharing_the_staging_table_do_not_lose_a_change(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for QA defect C30 (fixed).

    docs/load-types.md "The standard load sequence": "5. Write the staging table. The
    staging table (one per target, named by the staging layer settings) is dropped and
    rewritten with this load's change set"; "6. Load the target from staging, and only
    from staging"; "7. Record progress"; "INCREMENTAL_CDC": "After every load, the
    target's business columns hold exactly the source snapshot at V"; step 4: "L == V:
    the source is unchanged. Nothing is written".

    Interleaving (Events placed in LoadStrategy._write_staging):
    1. run R1 pins V1 (source change c1 = UPDATE id 1) and stops just before writing
       staging;
    2. the source gets change c2 (UPDATE id 2, version V2); run R2 starts, pins V2,
       writes its change set {c1, c2} to the shared staging table and stops before
       loading the target;
    3. R1 drops the staging table, rewrites it with {c1}, merges it, records V1;
    4. R2 continues: it loads the target "from staging" - which now holds R1's {c1} -
       and records handuflow.sourceVersion = V2.

    Correct behaviour: after every successful run, the target equals the source at its
    recorded handuflow.sourceVersion, and a further run with no source change keeps it
    so. Today c2 is lost for good: the target claims V2 but holds id 2's old value, and
    the next run returns UNCHANGED.
    """

    spark = world.spark
    source = Source(world, "s", random.Random(31)).create(rows=6)
    project = _one_feed_project(world, tmp_path, "INCREMENTAL_CDC")
    first = run_project(spark, project)
    assert first.success, (first.result, repr(first.error))
    world.sql(f"UPDATE {source.table} SET amount = 1111 WHERE id = 1")  # c1 -> V1
    v1 = source.version()

    r1_at_staging = threading.Event()
    r2_staged = threading.Event()
    r1_done = threading.Event()
    original_write = LoadStrategy._write_staging
    original_execute = IncrementalLoadStrategy.execute

    def write_staging(self, frame):  # noqa: ANN001, ANN202 - strategy method
        name = threading.current_thread().name
        if name == "R1":
            r1_at_staging.set()
            wait(r2_staged, "R2's staging write")
            return original_write(self, frame)
        staged = original_write(self, frame)
        r2_staged.set()
        wait(r1_done, "R1's load")
        return staged

    def execute(self):  # noqa: ANN001, ANN202 - strategy method
        try:
            return original_execute(self)
        finally:
            if threading.current_thread().name == "R1":
                r1_done.set()

    monkeypatch.setattr(LoadStrategy, "_write_staging", write_staging)
    monkeypatch.setattr(IncrementalLoadStrategy, "execute", execute)

    def r2_job():
        wait(r1_at_staging, "R1 pinning V1")
        world.sql(f"UPDATE {source.table} SET amount = 2222 WHERE id = 2")  # c2 -> V2
        return run_project(spark, project, close=False, write=False)

    project.write()
    outcomes = run_in_threads(
        [("R1", lambda: run_project(spark, project, close=False, write=False)), ("R2", r2_job)]
    )
    close_logger(project.system_name)
    monkeypatch.undo()
    v2 = source.version()
    assert v2 == v1 + 1

    recorded = int(table_property(spark, world.tgt("t"), "handuflow.sourceVersion"))
    after_overlap = table_rows(spark, world.tgt("t"))
    third = run_project(spark, project)
    after_third = table_rows(spark, world.tgt("t"))
    by_id = {r["id"]: r["amount"] for r in after_third}
    record_evidence(
        "overlap_cdc_staging",
        {
            "v1": v1,
            "v2": v2,
            "outcomes": {
                n: {"success": o.success, "error": repr(o.error)} for n, o in outcomes.items()
            },
            "recorded_source_version_after_overlap": recorded,
            "third_run": {"success": third.success, "error": repr(third.error)},
            "recorded_source_version_after_third_run": table_property(
                spark, world.tgt("t"), "handuflow.sourceVersion"
            ),
            "amount_id1_id2_after_third_run": [by_id.get(1), by_id.get(2)],
            "target_history": history_operations(spark, world.tgt("t")),
        },
    )
    assert third.success, (third.result, repr(third.error))
    assert_same_rows(
        snapshot(spark, source.table, recorded),
        after_overlap,
        COLUMNS,
        label=f"target after the overlapping runs vs source@recorded version {recorded}",
    )
    assert_same_rows(
        snapshot(spark, source.table, v2),
        after_third,
        COLUMNS,
        label="target after a further run with no source change vs source@V2",
    )
