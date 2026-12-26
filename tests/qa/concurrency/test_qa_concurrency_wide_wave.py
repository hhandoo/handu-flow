"""Ten independent feeds of all four load types in ONE parallel wave, repeated trials.

docs/ARCHITECTURE.md "Run lifecycle" step 6: "the feeds of one wave run in a thread pool
(one thread per feed)"; "Concurrency and consistency": "Feeds in the same wave share one
SparkSession and run in parallel threads. Each feed's target is written in a single Delta
commit". docs/load-types.md: FULL_LOAD "An exact copy of the source"; INCREMENTAL_CDC
"After every load, the target's business columns hold exactly the source snapshot at V";
SCD_TYPE_2 "These rules hold after every load"; APPEND_LOAD "Every row ever added to the
source"; "Metadata columns"; "Reference / Table properties". docs/CONFIGURATION.md
[STAGING_LAYER]: one staging table per target.

Several feeds read the same source (three sources, ten feeds, ten targets). Every trial
changes the sources with seeded random commits, runs the project once and compares every
target with an oracle built from the source read with Delta time travel at the version
the run pinned.
"""

from __future__ import annotations

import random
import time
from pathlib import Path

import pytest
from hf_qa_concurrency_harness import (
    COLUMNS,
    KEY,
    SIDE_OPERATIONS,
    ExecutionRecorder,
    Source,
    check_copy_target,
    data_commits,
    keyed_states,
    log_files,
    operations_after,
    record_evidence,
    run_project,
    scd2_actual_history,
    scd2_expected_history,
    target_version,
)
from hf_qa_helpers import (
    RESTORE_POINTS,
    Project,
    World,
    assert_same_rows,
    check_scd2_invariants,
    snapshot,
    table_property,
    table_rows,
)

TRIALS = 4  # changed-source trials after the initial run: 5 parallel runs in all

FEEDS = {
    # feed id: (load type, source)
    "f00": ("FULL_LOAD", "app"),
    "f01": ("APPEND_LOAD", "app"),
    "f02": ("APPEND_LOAD", "app"),
    "f03": ("FULL_LOAD", "m1"),
    "f04": ("INCREMENTAL_CDC", "m1"),
    "f05": ("INCREMENTAL_CDC", "m1"),
    "f06": ("SCD_TYPE_2", "m1"),
    "f07": ("FULL_LOAD", "m2"),
    "f08": ("INCREMENTAL_CDC", "m2"),
    "f09": ("SCD_TYPE_2", "m2"),
}


def _feed(world: World, feed_id: str) -> dict:
    load_type, source = FEEDS[feed_id]
    return {
        "feed_meta": {"unique_identifier": feed_id, "vacuum_hours": 168},
        "load_details": {"type": load_type},
        "source": {
            "catalog": None,
            "namespace": [world.source_db],
            "name": source,
            "format": "delta",
        },
        "target": {
            "catalog": None,
            "namespace": [world.target_db],
            "name": f"t_{feed_id}",
            "format": "delta",
        },
        "feed_specs": {"primary_key": "id"},
        "data_quality_checks": [
            {
                "check_group_identifier": f"{feed_id}_ids",
                "description": "ids are present",
                "run_type": "POST_LOAD",
                "column": "id",
                "checks": [{"name": "null_check"}],
            }
        ],
    }


def test_ten_feeds_in_one_parallel_wave_match_the_oracle_on_every_trial(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Invariant per load type (quoted in the module docstring), checked after the
    initial run and after each of 4 changed-source trials (5 parallel runs in all): complete row multisets on the
    business columns, recomputed __x_row_hash, __x_load_type, __x_source_version and
    __x_run_id, the progress properties, exactly ONE data commit per target per run
    (other commits only progress and maintenance), SCD2 invariants and full SCD2 history
    from the source states at every pinned version, one thread per feed, one staging
    table per target."""

    spark = world.spark
    rng = random.Random(20261223)
    sources = {
        "app": Source(world, "app", rng, append_only=True).create(),
        "m1": Source(world, "m1", rng).create(),
        "m2": Source(world, "m2", rng).create(),
    }
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    for feed_id in FEEDS:
        project.add_feed(f"{feed_id}.yml", _feed(world, feed_id))

    recorder = ExecutionRecorder().install(monkeypatch)
    # APPEND_LOAD oracle: which run and which source commit first brought each id.
    appended_by: dict[int, tuple[str, int]] = {}
    scd2_states: dict[str, list[dict]] = {"f06": [], "f09": []}
    run_ids: list[str] = []

    for trial in range(TRIALS + 1):
        if trial:
            before_app = set(sources["app"].live)
            app_versions_before = sources["app"].version()
            for source in sources.values():
                source.mutate()
            new_app_ids = set(sources["app"].live) - before_app
        pinned = {name: source.version() for name, source in sources.items()}
        before = {f: target_version(spark, world.tgt(f"t_{f}")) for f in FEEDS}
        recorder.clear()

        outcome = run_project(spark, project)
        checks_started = time.monotonic()
        label = f"trial {trial}"
        assert outcome.error is None, (label, repr(outcome.error))
        assert outcome.result.success, (label, outcome.result)
        assert outcome.result.stage == "COMPLETED"
        run_id = outcome.result.run_id
        assert run_id not in run_ids
        run_ids.append(run_id)

        # One thread per feed, every feed exactly once, all on wave-0 threads.
        assert sorted(recorder.feeds()) == sorted(FEEDS), label
        threads = {e.thread for e in recorder.executions}
        assert len(threads) == len(FEEDS), (label, threads)
        assert all(t.startswith("handuflow-wave-0") for t in threads), threads
        assert all(e.ok for e in recorder.executions), label

        # APPEND_LOAD oracle bookkeeping: the commit version that inserted each id.
        if trial == 0:
            for i in sources["app"].live:
                appended_by[i] = (run_id, pinned["app"])
        else:
            inserted = [
                r
                for r in spark.read.format("delta")
                .option("readChangeFeed", "true")
                .option("startingVersion", app_versions_before + 1)
                .option("endingVersion", pinned["app"])
                .table(sources["app"].table)
                .collect()
                if r["_change_type"] == "insert"
            ]
            assert {r["id"] for r in inserted} == new_app_ids
            for r in inserted:
                appended_by[r["id"]] = (run_id, int(r["_commit_version"]))

        for feed_id, (load_type, source_name) in FEEDS.items():
            target = world.tgt(f"t_{feed_id}")
            source = sources[source_name].table
            version = pinned[source_name]
            flabel = f"{label} {feed_id} {load_type}"

            ops = operations_after(spark, target, before[feed_id])
            assert len(data_commits(ops)) == 1, (flabel, ops)
            assert set(ops) - set(data_commits(ops)) <= SIDE_OPERATIONS, (flabel, ops)
            assert table_property(spark, target, "handuflow.sourceTableId") is not None

            if load_type == "SCD_TYPE_2":
                rows = table_rows(spark, target)
                current = [r for r in rows if r["__x_is_current"]]
                assert_same_rows(snapshot(spark, source, version), current, COLUMNS, label=flabel)
                assert check_scd2_invariants(rows, KEY) == [], flabel
                scd2_states[feed_id].append(
                    keyed_states(snapshot(spark, source, version), KEY, COLUMNS)
                )
                expected = scd2_expected_history(scd2_states[feed_id])
                actual = scd2_actual_history(rows, KEY, COLUMNS)
                assert actual == expected, flabel
                assert table_property(spark, target, "handuflow.sourceVersion") == str(version)
                continue

            rows = check_copy_target(
                spark, target, source, version, COLUMNS, load_type, label=flabel
            )
            if load_type == "FULL_LOAD":
                assert {r["__x_run_id"] for r in rows} == {run_id}, flabel
                assert {r["__x_source_version"] for r in rows} == {version}, flabel
            elif load_type == "APPEND_LOAD":
                for r in rows:
                    assert (r["__x_run_id"], r["__x_source_version"]) == appended_by[r["id"]], (
                        flabel,
                        r,
                    )
            else:  # INCREMENTAL_CDC: keys unique, new rows carry this run's id
                assert len({r["id"] for r in rows}) == len(rows), flabel
                if trial == 0:
                    assert {r["__x_run_id"] for r in rows} == {run_id}, flabel

        # One staging table per target (docs/CONFIGURATION.md [STAGING_LAYER]).
        staging = [
            r["tableName"]
            for r in spark.sql(f"SHOW TABLES IN {world.staging_db}").collect()
            if r["tableName"] != RESTORE_POINTS
        ]
        assert len(staging) == len(set(staging)) == len(FEEDS), staging
        # One log file per run, named after its run id; 10 feed threads logged through
        # one handler: every feed's start and success line is there exactly once.
        [run_log] = [p for p in log_files(project) if run_id in p.name]
        lines = run_log.read_text(encoding="utf-8").splitlines()
        for feed_id in FEEDS:
            assert sum(line.endswith(f"[Wave 0] Starting feed: {feed_id}") for line in lines) == 1
            assert sum(line.endswith(f"[Wave 0] Feed succeeded: {feed_id}") for line in lines) == 1
        assert lines and all(" - " in line for line in lines), "a log line was mangled"
        record_evidence(
            "wide_wave_trials",
            {
                "trial": trial,
                "run_id": run_id,
                "pinned": pinned,
                "run_seconds": round(outcome.seconds, 1),
                "check_seconds": round(time.monotonic() - checks_started, 1),
                "threads": sorted(threads),
                "max_concurrent_feeds": recorder.max_active,
                "result": "all 10 targets matched the oracle",
            },
        )

    assert len(log_files(project)) == TRIALS + 1
