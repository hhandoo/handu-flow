"""Two Orchestrator instances on DIFFERENT projects, running at the same time in one
driver process and sharing one staging namespace, repeated trials.

docs/ARCHITECTURE.md: handu-flow "is a library: it runs inside your Spark driver process
and uses the SparkSession you pass in. It has no server, scheduler or database of its
own; state lives in your tables (Delta table properties) and in the project directory
(logs)." docs/CONFIGURATION.md [STAGING_LAYER]: the staging table of each feed is
"<table_prefix><target namespace>_<hash>__<target name><table_suffix> in the given
catalog and namespace"; [LOGGING] "standard (one file per run)"; [DEFAULT] system_name
"Also the logger name".

Project P1 (system name X1) and project P2 (system name X2) have three feeds each, all
four load types between them, different targets, one staging namespace, and two feeds
(one per project) that read the same append-only source. A Barrier placed at the start
of LoadDispatcher.dispatch_plan makes the two runs dispatch at the same moment, so six
feeds load concurrently.
"""

from __future__ import annotations

import random
import re
import threading
from pathlib import Path

import pytest
from hf_qa_concurrency_harness import (
    COLUMNS,
    KEY,
    Source,
    check_copy_target,
    data_commits,
    keyed_states,
    log_files,
    operations_after,
    record_evidence,
    run_in_threads,
    run_project,
    scd2_actual_history,
    scd2_expected_history,
    target_version,
    wait,
)
from hf_qa_helpers import (
    RESTORE_POINTS,
    Project,
    World,
    assert_same_rows,
    check_scd2_invariants,
    close_logger,
    feed_yaml,
    snapshot,
    table_rows,
    unique_tag,
)

from handuflow.data_flow_manager.load_dispatcher import LoadDispatcher

TRIALS = 4  # changed-source trials after the initial run: 5 concurrent pairs of runs

FEEDS = {
    "P1": {"a1": ("FULL_LOAD", "s1"), "b1": ("INCREMENTAL_CDC", "s1"), "c1": ("APPEND_LOAD", "sa")},
    "P2": {"a2": ("SCD_TYPE_2", "s2"), "b2": ("FULL_LOAD", "s2"), "c2": ("INCREMENTAL_CDC", "sa")},
}


def test_two_projects_running_at_once_in_one_process_stay_isolated_and_correct(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Per trial (initial + 4 changed-source trials): both runs succeed with distinct
    run ids; all six targets equal the oracle at the versions pinned for the trial
    (FULL_LOAD and INCREMENTAL_CDC: source snapshot; APPEND_LOAD on an append-only
    source: source snapshot; SCD_TYPE_2: current rows, invariants and the full history);
    exactly one data commit per target per run; the shared staging namespace holds one
    staging table per target (six); each run's log holds its own feeds' lines and none
    of the other project's.
    """

    spark = world.spark
    rng = random.Random(2026)
    sources = {
        "s1": Source(world, "s1", rng).create(),
        "s2": Source(world, "s2", rng).create(),
        "sa": Source(world, "sa", rng, append_only=True).create(),
    }
    tag = unique_tag()
    projects = {}
    for name, feeds in FEEDS.items():
        project = Project(
            tmp_path / name, staging_db=world.staging_db, system_name=f"HFQA{name}{tag}"
        )
        for feed, (load_type, source) in feeds.items():
            project.add_feed(
                f"{feed}.yml",
                feed_yaml(
                    feed, load_type, (world.source_db, source), (world.target_db, f"t_{feed}")
                ),
            )
        project.write()
        projects[name] = project

    sync: dict = {}
    original_dispatch = LoadDispatcher.dispatch_plan

    def dispatch_plan(self, plan):  # noqa: ANN001, ANN202 - dispatcher method
        wait(sync["barrier"], "both runs to reach dispatch")
        return original_dispatch(self, plan)

    monkeypatch.setattr(LoadDispatcher, "dispatch_plan", dispatch_plan)
    scd2_states: list[dict] = []
    all_feeds = {feed: spec for feeds in FEEDS.values() for feed, spec in feeds.items()}

    for trial in range(TRIALS + 1):
        if trial:
            for source in sources.values():
                source.mutate()
        pinned = {name: source.version() for name, source in sources.items()}
        before = {f: target_version(spark, world.tgt(f"t_{f}")) for f in all_feeds}
        sync["barrier"] = threading.Barrier(2)
        outcomes = run_in_threads(
            [
                (name, lambda p=project: run_project(spark, p, close=False, write=False))
                for name, project in projects.items()
            ]
        )
        for project in projects.values():
            close_logger(project.system_name)
        label = f"trial {trial}"
        assert all(o.success for o in outcomes.values()), (
            label,
            {n: (o.result, repr(o.error)) for n, o in outcomes.items()},
        )
        run_ids = {n: o.result.run_id for n, o in outcomes.items()}
        assert len(set(run_ids.values())) == 2

        for feed, (load_type, source_name) in all_feeds.items():
            target, source = world.tgt(f"t_{feed}"), sources[source_name].table
            version = pinned[source_name]
            ops = operations_after(spark, target, before[feed])
            assert len(data_commits(ops)) == 1, (label, feed, ops)
            if load_type == "SCD_TYPE_2":
                rows = table_rows(spark, target)
                expected = snapshot(spark, source, version)
                assert_same_rows(expected, [r for r in rows if r["__x_is_current"]], COLUMNS)
                assert check_scd2_invariants(rows, KEY) == [], (label, feed)
                scd2_states.append(keyed_states(expected, KEY, COLUMNS))
                assert scd2_actual_history(rows, KEY, COLUMNS) == scd2_expected_history(
                    scd2_states
                ), (label, feed)
            else:
                check_copy_target(spark, target, source, version, COLUMNS, load_type, label=label)

        staging = [
            r["tableName"]
            for r in spark.sql(f"SHOW TABLES IN {world.staging_db}").collect()
            if r["tableName"] != RESTORE_POINTS
        ]
        assert sorted(n.rsplit("__", 2)[-2] for n in staging) == sorted(
            f"t_{f}" for f in all_feeds
        ), staging

        leaks = {}
        for name, project in projects.items():
            other = next(n for n in FEEDS if n != name)
            [log] = [p for p in log_files(project) if run_ids[name] in p.name]
            text = log.read_text(encoding="utf-8")
            tokens = set(re.split(r"[\s:\[\]`.,]+", text))
            for feed in FEEDS[name]:
                assert f"Feed succeeded: {feed}" in text, (label, name, feed)
            leaks[name] = sorted(tokens & set(FEEDS[other]))
            assert f"HFQA{other}{tag}" not in text, (label, name)
        assert leaks == {"P1": [], "P2": []}, (label, leaks)
        record_evidence(
            "two_projects_trials",
            {
                "trial": trial,
                "pinned": pinned,
                "run_seconds": {n: round(o.seconds, 1) for n, o in outcomes.items()},
                "staging_tables": len(staging),
                "result": "six targets matched the oracle; logs isolated",
            },
        )
