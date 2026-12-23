"""Failing feeds inside a parallel wave, through Orchestrator.run(), repeated trials.

Documented behaviour (quoted in each test):

- docs/ARCHITECTURE.md "Run lifecycle" 6: "A failed feed stops the later waves and raises
  DataFlowError (HF-DISPATCH-002)."
- docs/ARCHITECTURE.md "Concurrency and consistency": "Each feed's target is written in a
  single Delta commit, so a target is never left half-written. There is **no**
  atomicity across tables: if a wave fails, feeds that already committed stay
  committed."
- docs/API_REFERENCE.md Orchestrator: "A load failure is logged and raised as
  DataFlowError (HF-DISPATCH-002) with the failing feed's exception as __cause__."
- docs/load-types.md Preconditions: "Source has delta.enableChangeDataFeed = true |
  APPEND_LOAD, INCREMENTAL_CDC, SCD_TYPE_2 | load | CHANGE_FEED_NOT_ENABLED" and "Any
  failure stops the load before anything is written."

The failure is injected with real configuration that passes validation and fails at load
time: two change-feed feeds (Y: INCREMENTAL_CDC, Z: APPEND_LOAD) read sources without the
change data feed. Plan:

    wave 0 (parallel): A FULL_LOAD s1, U INCREMENTAL_CDC s2, Y (fails), Z (fails)
    wave 1 (parallel): B <- A, W <- U, DZ <- Z
"""

from __future__ import annotations

import random
from pathlib import Path

import pytest
from hf_qa_concurrency_harness import (
    BUSINESS_SCHEMA,
    COLUMNS,
    KEY,
    ExecutionRecorder,
    Source,
    check_copy_target,
    data_commits,
    error_chain,
    operations_after,
    read_logs,
    record_evidence,
    run_project,
    table_exists,
    target_version,
)
from hf_qa_helpers import (
    Project,
    World,
    assert_same_rows,
    check_scd2_invariants,
    feed_yaml,
    snapshot,
    table_rows,
)

from handuflow.data_flow_manager.exceptions import LoadExecutionError
from handuflow.platform.exceptions import DataFlowError, HanduflowError

TRIALS = 5
WAVE0 = ["A", "U", "Y", "Z"]
WAVE1 = ["B", "DZ", "W"]
FAILING = ["Y", "Z"]


def _project(world: World, tmp_path: Path) -> Project:
    s, t = world.source_db, world.target_db
    project = Project(tmp_path / "wave_failure", staging_db=world.staging_db)
    project.add_feed("a.yml", feed_yaml("A", "FULL_LOAD", (s, "s1"), (t, "t_a")))
    project.add_feed("u.yml", feed_yaml("U", "INCREMENTAL_CDC", (s, "s2"), (t, "t_u")))
    project.add_feed("y.yml", feed_yaml("Y", "INCREMENTAL_CDC", (s, "ny"), (t, "t_y")))
    project.add_feed("z.yml", feed_yaml("Z", "APPEND_LOAD", (s, "nz"), (t, "t_z")))
    project.add_feed(
        "w1/b.yml",
        feed_yaml(
            "B",
            "FULL_LOAD",
            (t, "t_a"),
            (t, "t_b"),
            depends_on=["A"],
            enforce_schema=BUSINESS_SCHEMA,
        ),
    )
    project.add_feed(
        "w1/w.yml", feed_yaml("W", "SCD_TYPE_2", (s, "s2"), (t, "t_w"), depends_on=["U"])
    )
    project.add_feed(
        "w1/dz.yml", feed_yaml("DZ", "FULL_LOAD", (s, "nz"), (t, "t_dz"), depends_on=["Z"])
    )
    return project


def _sources(world: World, seed: int) -> dict[str, Source]:
    rng = random.Random(seed)
    return {
        "s1": Source(world, "s1", rng).create(),
        "s2": Source(world, "s2", rng).create(),
        "ny": Source(world, "ny", rng).create(change_feed=False),
        "nz": Source(world, "nz", rng, append_only=True).create(change_feed=False),
    }


def _staging_tables(world: World) -> list[str]:
    if not world.spark.catalog.databaseExists(world.staging_db):
        return []
    return [r["tableName"] for r in world.spark.sql(f"SHOW TABLES IN {world.staging_db}").collect()]


def test_a_failing_feed_in_a_parallel_wave_commits_its_siblings_and_stops_later_waves(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Documented behaviour (module docstring), 5 trials with changed sources, then a
    recovery run once the two sources get the change data feed.

    Per trial: Orchestrator.run() raises LoadExecutionError (a DataFlowError,
    HF-DISPATCH-002, wave 0, feeds [Y, Z]) chained to one failing feed's
    CHANGE_FEED_NOT_ENABLED (HF-LOAD-011); no RunResult is returned. Every wave-0 feed
    ran to completion: A and U committed exactly one data commit each and equal the
    oracle; Y and Z wrote nothing (no target, no staging table). No wave-1 feed ran -
    not B and W (whose dependencies succeeded) and not DZ - and none of their targets
    exist. The run log records both failures and no later wave. Recovery: the next run
    succeeds and every target, including the never-run dependents, equals the oracle.
    """

    spark = world.spark
    t = world.target_db
    sources = _sources(world, seed=777)
    project = _project(world, tmp_path)
    recorder = ExecutionRecorder().install(monkeypatch)
    causes: list[str] = []

    for trial in range(TRIALS):
        if trial:
            for source in sources.values():
                source.mutate()
        pinned = {name: source.version() for name, source in sources.items()}
        before = {f: target_version(spark, f"{t}.t_{f.lower()}") for f in ("A", "U")}
        recorder.clear()
        outcome = run_project(spark, project)
        label = f"trial {trial}"

        error = outcome.error
        assert outcome.result is None, (label, outcome.result)
        assert isinstance(error, LoadExecutionError), (label, repr(error))
        assert isinstance(error, DataFlowError) and error.code == "HF-DISPATCH-002"
        assert error.context["wave"] == 0 and error.context["feeds"] == FAILING, error.context
        assert [r.unique_identifier for r in error.failed_results] == FAILING
        for failed in error.failed_results:
            assert not failed.success and failed.wave_index == 0
            assert isinstance(failed.error, HanduflowError) and failed.error.code == "HF-LOAD-011"
        cause = error.__cause__
        assert isinstance(cause, HanduflowError) and cause.code == "HF-LOAD-011", repr(cause)
        assert cause.context["feed"] in FAILING
        causes.append(cause.context["feed"])
        assert error_chain(error)[1] is cause

        # Wave 0 ran to completion, wave 1 never started.
        assert sorted(recorder.feeds()) == WAVE0, (label, recorder.feeds())
        assert {e.feed for e in recorder.executions if e.ok} == {"A", "U"}
        assert len({e.thread for e in recorder.executions}) == 4

        # A and U committed (no cross-table atomicity) and equal the oracle.
        check_copy_target(
            spark, f"{t}.t_a", sources["s1"].table, pinned["s1"], COLUMNS, "FULL_LOAD"
        )
        check_copy_target(
            spark, f"{t}.t_u", sources["s2"].table, pinned["s2"], COLUMNS, "INCREMENTAL_CDC"
        )
        for feed in ("A", "U"):
            ops = operations_after(spark, f"{t}.t_{feed.lower()}", before[feed])
            assert len(data_commits(ops)) == 1, (label, feed, ops)
        # The failing feeds and every wave-1 feed wrote nothing.
        for name in ("t_y", "t_z", "t_b", "t_w", "t_dz"):
            assert not table_exists(spark, f"{t}.{name}"), (label, name)
        # Staging names are <prefix><ns>_<hash>__<target><suffix>: only A's and U's exist.
        staged = _staging_tables(world)
        assert sorted(n.rsplit("__", 2)[-2] for n in staged) == ["t_a", "t_u"], staged

        text = read_logs(project)
        failed_lines = [line for line in text.splitlines() if "Feed failed: " in line]
        assert any("[Wave 0] Feed failed: Y" in line for line in failed_lines)
        assert any("[Wave 0] Feed failed: Z" in line for line in failed_lines)
        assert "Dispatching wave 1" not in text
        assert "Loading failed, terminating workflow" in text

        record_evidence(
            "wave_failure_trials",
            {
                "trial": trial,
                "error": error.to_dict(),
                "cause_feed": cause.context["feed"],
                "executed": sorted(recorder.feeds()),
                "committed": ["A", "U"],
                "not_created": ["t_y", "t_z", "t_b", "t_w", "t_dz"],
                "run_seconds": round(outcome.seconds, 1),
            },
        )

    # The chained cause is the same feed every time (first failed feed in id order).
    assert set(causes) == {"Y"}, causes

    # Recovery: give the two sources the change data feed and run again.
    for name in ("ny", "nz"):
        world.sql(
            f"ALTER TABLE {sources[name].table} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
    pinned = {name: source.version() for name, source in sources.items()}
    recorder.clear()
    outcome = run_project(spark, project)
    assert outcome.error is None, repr(outcome.error)
    assert outcome.result.success, outcome.result
    assert sorted(recorder.feeds()) == sorted(WAVE0 + WAVE1)
    check_copy_target(spark, f"{t}.t_a", sources["s1"].table, pinned["s1"], COLUMNS, "FULL_LOAD")
    check_copy_target(
        spark, f"{t}.t_y", sources["ny"].table, pinned["ny"], COLUMNS, "INCREMENTAL_CDC"
    )
    check_copy_target(spark, f"{t}.t_z", sources["nz"].table, pinned["nz"], COLUMNS, "APPEND_LOAD")
    check_copy_target(spark, f"{t}.t_dz", sources["nz"].table, pinned["nz"], COLUMNS, "FULL_LOAD")
    assert_same_rows(
        snapshot(spark, sources["s1"].table, pinned["s1"]),
        table_rows(spark, f"{t}.t_b"),
        COLUMNS,
        label="t_b",
    )
    w_rows = table_rows(spark, f"{t}.t_w")
    assert_same_rows(
        snapshot(spark, sources["s2"].table, pinned["s2"]),
        [r for r in w_rows if r["__x_is_current"]],
        COLUMNS,
        label="t_w",
    )
    assert check_scd2_invariants(w_rows, KEY) == []


def test_the_wave_failure_tells_the_caller_which_feeds_committed(
    world: World, tmp_path: Path
) -> None:
    """QA-DEFECT C52.

    docs/ARCHITECTURE.md "Concurrency and consistency": "There is **no** atomicity across
    tables: if a wave fails, feeds that already committed stay committed." docs/
    API_REFERENCE.md: "A load failure is logged and raised as DataFlowError
    (HF-DISPATCH-002)"; Orchestrator.run() returns no RunResult in that case, so the
    raised error is the caller's only programmatic record of the run.

    Invariant, not stated in docs: because committed feeds stay committed, the error
    raised for a failed wave must identify the feeds that committed in this run (here A
    and U in wave 0), so the caller can tell which targets the failed run changed.
    LoadExecutionError carries only ``failed_results`` and ``context = {wave, feeds}``
    with the FAILED ids; the successful results (A, U) are dropped with the PlanResult.
    """

    _sources(world, seed=99)
    outcome = run_project(world.spark, _project(world, tmp_path))
    error = outcome.error
    assert isinstance(error, LoadExecutionError), repr(error)
    reported = error.to_dict()
    exposed: set[str] = set()
    for value in (
        *reported["context"].values(),
        *(getattr(error, name, None) for name in ("results", "plan_result", "succeeded")),
    ):
        if isinstance(value, (list, tuple, set)):
            exposed.update(str(getattr(v, "unique_identifier", v)) for v in value)
        elif value is not None and hasattr(value, "results"):
            exposed.update(r.unique_identifier for r in value.results if r.success)
    record_evidence(
        "wave_failure_report",
        {
            "to_dict": reported,
            "public_attributes": [n for n in dir(error) if not n.startswith("_")],
        },
    )
    assert {"A", "U"} <= exposed, (
        f"the wave failure reports only {sorted(exposed)}; the committed feeds A and U are "
        f"not reported: {reported}"
    )
