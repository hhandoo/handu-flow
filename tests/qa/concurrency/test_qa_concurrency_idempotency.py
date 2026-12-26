"""Repeated Orchestrator runs of one project: idempotency across runs, no change to the
caller's Spark session.

docs/load-types.md "The standard load sequence" step 4: "L == V: the source is
unchanged. Nothing is written to staging or target. The result is a successful
LoadResult with 0 rows." "Reference / LoadResult": load_mode "UNCHANGED". docs/
ARCHITECTURE.md: "Incremental loads are safe to re-run". base.py's own design note
(maintenance): a session-wide switch "would affect every other feed running on the same
SparkSession" - so a run must leave the session's runtime configuration as it found it.
"""

from __future__ import annotations

import random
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
    history,
    log_files,
    operations_after,
    record_evidence,
    run_project,
)
from hf_qa_helpers import (
    RESTORE_POINTS,
    Project,
    World,
    assert_same_rows,
    check_scd2_invariants,
    feed_yaml,
    snapshot,
    table_rows,
)

# Delta Lake itself records the version of the session's last commit in the session
# conf on every commit (any writer, not handu-flow); it is not a setting.
DELTA_SESSION_BOOKKEEPING = {"spark.databricks.delta.lastCommitVersionInSession"}


def _session_conf(spark) -> dict[str, str]:  # noqa: ANN001
    return {k: v for k, v in spark.conf.getAll.items() if k not in DELTA_SESSION_BOOKKEEPING}


FEEDS = {
    "full": ("FULL_LOAD", "s"),
    "append": ("APPEND_LOAD", "sa"),
    "cdc": ("INCREMENTAL_CDC", "s"),
    "scd2": ("SCD_TYPE_2", "s"),
}


def _state(world: World) -> dict:
    """Everything a no-op run must leave unchanged, per target and staging table."""

    spark = world.spark
    state = {}
    for feed in FEEDS:
        table = world.tgt(f"t_{feed}")
        rows = sorted(
            tuple(sorted((k, str(v)) for k, v in r.items())) for r in table_rows(spark, table)
        )
        props = {
            r["key"]: r["value"]
            for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
            if not r["key"].startswith("delta.lastUpdateVersion")
        }
        state[table] = {"history": history(spark, table), "rows": rows, "properties": props}
    for r in spark.sql(f"SHOW TABLES IN {world.staging_db}").collect():
        if r["tableName"] == RESTORE_POINTS:  # one row more after every complete run
            continue
        staging = f"{world.staging_db}.{r['tableName']}"
        state[staging] = {"history": history(spark, staging)}
    return state


def test_repeated_runs_are_idempotent_and_leave_the_spark_session_untouched(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Five runs of one project with all four load types in one parallel wave:
    run 1 (initial), runs 2-3 (no source change), run 4 (after source changes),
    run 5 (no source change).

    After every unchanged run (2, 3, 5): the run succeeds; every feed's LoadResult is
    successful with load_mode UNCHANGED and 0 rows; no target and no staging table got
    a new commit; every target row (metadata columns included) and every table property
    is unchanged. After runs 1 and 4: each target got exactly one data commit and equals
    the oracle. After every run: the session's runtime configuration (spark.conf.getAll,
    without Delta's own spark.databricks.delta.lastCommitVersionInSession bookkeeping)
    is exactly what it was before the run (QA-REFUTES C54, session-configuration part)
    and each run has its own log file.
    """

    spark = world.spark
    rng = random.Random(303)
    sources = {
        "s": Source(world, "s", rng).create(rows=9),
        "sa": Source(world, "sa", rng, append_only=True).create(rows=9),
    }
    project = Project(tmp_path / "repeat", staging_db=world.staging_db)
    for feed, (load_type, source) in FEEDS.items():
        project.add_feed(
            f"{feed}.yml",
            feed_yaml(feed, load_type, (world.source_db, source), (world.target_db, f"t_{feed}")),
        )
    recorder = ExecutionRecorder().install(monkeypatch)
    evidence = []
    state = None
    for run in range(1, 6):
        if run == 4:
            for source in sources.values():
                source.mutate()
        changed = run in (1, 4)
        conf_before = _session_conf(spark)
        versions_before = {
            f: (state or {}).get(world.tgt(f"t_{f}"), {}).get("history") for f in FEEDS
        }
        recorder.clear()
        outcome = run_project(spark, project)
        assert outcome.success, (run, outcome.result, repr(outcome.error))
        assert _session_conf(spark) == conf_before, f"run {run} changed the session conf"
        results = {e.feed: e.result for e in recorder.executions}
        assert sorted(results) == sorted(FEEDS)
        new_state = _state(world)
        if changed:
            for feed, (load_type, source_name) in FEEDS.items():
                table = world.tgt(f"t_{feed}")
                last = versions_before[feed][-1][0] if versions_before[feed] else -1
                ops = operations_after(spark, table, last)
                assert len(data_commits(ops)) == 1, (run, feed, ops)
                assert set(ops) - set(data_commits(ops)) <= SIDE_OPERATIONS, (run, feed, ops)
                version = sources[source_name].version()
                if load_type == "SCD_TYPE_2":
                    rows = table_rows(spark, table)
                    current = [r for r in rows if r["__x_is_current"]]
                    assert_same_rows(
                        snapshot(spark, sources[source_name].table, version), current, COLUMNS
                    )
                    assert check_scd2_invariants(rows, KEY) == []
                else:
                    check_copy_target(
                        spark, table, sources[source_name].table, version, COLUMNS, load_type
                    )
                assert results[feed].load_mode in ("INITIAL", "INCREMENTAL", "RELOAD"), results[
                    feed
                ]
        else:
            for feed, result in results.items():
                assert result.success and result.load_mode == "UNCHANGED", (run, feed, result)
                assert (
                    result.records_read,
                    result.records_inserted,
                    result.records_updated,
                    result.records_deleted,
                    result.records_written,
                ) == (0, 0, 0, 0, 0), (run, feed, result)
            assert new_state == state, f"run {run} changed a target or staging table"
        state = new_state
        evidence.append(
            {
                "run": run,
                "modes": {f: r.load_mode for f, r in results.items()},
                "seconds": round(outcome.seconds, 1),
                "target_versions": {
                    t: s["history"][-1][0] for t, s in new_state.items() if "rows" in s
                },
            }
        )
    assert len(log_files(project)) == 5
    record_evidence("repeated_runs", {"runs": evidence})
