"""Dependency levels through Orchestrator.run(): a diamond A -> B, A -> C, (B, C) -> D.

docs/CONFIGURATION.md feed_meta: "depends_on: List of unique_identifiers that must finish
before this feed loads." docs/ARCHITECTURE.md "Run lifecycle": "5. Plan LoadPlanner orders
feeds by depends_on into waves"; "6. Dispatch LoadDispatcher runs the waves in order; the
feeds of one wave run in a thread pool (one thread per feed)". docs/load-types.md "The
standard load sequence" step 1 (pin V) and the per-type contracts.

The four feeds chain through each other's targets (enforce_schema selects the business
columns, so the metadata columns of the upstream target are not read as source columns):

- A: INCREMENTAL_CDC  raw source s      -> t_a
- B: SCD_TYPE_2       t_a               -> t_b   depends_on [A]
- C: FULL_LOAD        t_a               -> t_c   depends_on [A]
- D: FULL_LOAD        custom_selection joining t_c and the current rows of t_b
                                        -> t_d   depends_on [B, C]

The oracle for every level is derived from the RAW source alone (read with time travel at
the version A pinned): A, C and B's current rows equal it, and D equals it joined with
itself. A downstream feed that read its upstream before the upstream committed in the
same run would hold the previous run's data and fail the comparison.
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
    keyed_states,
    operations_after,
    read_logs,
    record_evidence,
    run_project,
    scd2_actual_history,
    scd2_expected_history,
    target_version,
)
from hf_qa_helpers import (
    Project,
    World,
    assert_same_rows,
    check_scd2_invariants,
    feed_yaml,
    latest_data_version,
    snapshot,
    table_property,
    table_rows,
)

TRIALS = 4  # changed-source trials after the initial run: 5 runs in all
CDF_DEFAULT = "spark.databricks.delta.properties.defaults.enableChangeDataFeed"


def _diamond(world: World, project: Project) -> None:
    src = (world.source_db, "s")
    t = world.target_db
    project.add_feed("a.yml", feed_yaml("A", "INCREMENTAL_CDC", src, (t, "t_a")))
    project.add_feed(
        "level1/b.yml",
        feed_yaml(
            "B",
            "SCD_TYPE_2",
            (t, "t_a"),
            (t, "t_b"),
            depends_on=["A"],
            enforce_schema=BUSINESS_SCHEMA,
        ),
    )
    project.add_feed(
        "level1/c.yml",
        feed_yaml(
            "C",
            "FULL_LOAD",
            (t, "t_a"),
            (t, "t_c"),
            depends_on=["A"],
            enforce_schema=BUSINESS_SCHEMA,
        ),
    )
    project.files["sql/d.sql"] = (
        f"SELECT c.id, c.name, c.amount, b.amount AS b_amount FROM {t}.t_c c "
        f"JOIN {t}.t_b b ON b.id = c.id WHERE b.__x_is_current = true"
    )
    project.add_feed(
        "level2/d.yml",
        feed_yaml(
            "D",
            "FULL_LOAD",
            (t, "t_c"),
            (t, "t_d"),
            depends_on=["B", "C"],
            custom_selection={"enabled": True, "sql_file": "sql/d.sql"},
        ),
    )


@pytest.fixture
def chained_targets_have_change_feed(world: World):
    """The upstream targets t_a feeds B, an SCD_TYPE_2 feed, which needs the change data
    feed on its source; new tables of this test get it by the session default."""

    spark = world.spark
    previous = spark.conf.get(CDF_DEFAULT, None)
    spark.conf.set(CDF_DEFAULT, "true")
    yield
    if previous is None:
        spark.conf.unset(CDF_DEFAULT)
    else:
        spark.conf.set(CDF_DEFAULT, previous)


def test_diamond_dependencies_run_in_order_and_every_level_sees_fresh_upstream_data(
    world: World,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    chained_targets_have_change_feed: None,
) -> None:
    """depends_on contract (module docstring), 5 runs (initial + 4 changed-source
    trials). Per run: plan = 3 waves [A], [B, C] (parallel, one thread each), [D];
    every execution of a wave starts after every execution of the previous wave ended;
    B and C pinned the version of t_a that A committed in THIS run, D pinned the
    version C committed in this run; every target equals the oracle derived from the
    raw source; exactly one data commit per target per run; B keeps the SCD2
    invariants and the full history of the raw source's states."""

    spark = world.spark
    rng = random.Random(4242)
    source = Source(world, "s", rng).create(rows=10)
    project = Project(tmp_path / "diamond", staging_db=world.staging_db)
    _diamond(world, project)
    recorder = ExecutionRecorder().install(monkeypatch)
    states: list[dict] = []
    t = world.target_db

    for trial in range(TRIALS + 1):
        if trial:
            source.mutate()
        v = source.version()
        before = {
            name: target_version(spark, f"{t}.{name}") for name in ("t_a", "t_b", "t_c", "t_d")
        }
        recorder.clear()
        outcome = run_project(spark, project)
        label = f"trial {trial}"
        assert outcome.error is None, (label, repr(outcome.error))
        assert outcome.result.success, (label, outcome.result)

        # Ordering: wave by wave, B and C in parallel threads, A and D in the caller.
        runs = recorder.by_feed()
        assert sorted(runs) == ["A", "B", "C", "D"] and all(len(r) == 1 for r in runs.values())
        a, b, c, d = (runs[f][0] for f in "ABCD")
        assert a.finished <= min(b.started, c.started), label
        assert max(b.finished, c.finished) <= d.started, label
        assert b.thread != c.thread and {b.thread[:17], c.thread[:17]} == {"handuflow-wave-1_"}
        assert a.thread == d.thread == "MainThread", (a.thread, d.thread)
        text = read_logs(project)
        assert "[wave 1]  (2 feeds, parallel)  after: A" in text
        assert "[wave 2]  (1 feed, sequential)  after: B, C" in text

        # Every downstream feed pinned what its upstream committed in this run.
        t_a_version = latest_data_version(spark, f"{t}.t_a")
        assert table_property(spark, f"{t}.t_a", "handuflow.sourceVersion") == str(v)
        assert table_property(spark, f"{t}.t_b", "handuflow.sourceVersion") == str(t_a_version)
        assert table_property(spark, f"{t}.t_c", "handuflow.sourceVersion") == str(t_a_version)
        assert table_property(spark, f"{t}.t_d", "handuflow.sourceVersion") == str(
            latest_data_version(spark, f"{t}.t_c")
        )

        # Oracle from the raw source only.
        raw = snapshot(spark, source.table, v)
        check_copy_target(spark, f"{t}.t_a", source.table, v, COLUMNS, "INCREMENTAL_CDC")
        c_rows = table_rows(spark, f"{t}.t_c")
        assert_same_rows(raw, c_rows, COLUMNS, label=f"{label} t_c")
        assert {r["__x_run_id"] for r in c_rows} == {outcome.result.run_id}
        b_rows = table_rows(spark, f"{t}.t_b")
        assert_same_rows(raw, [r for r in b_rows if r["__x_is_current"]], COLUMNS, label=label)
        assert check_scd2_invariants(b_rows, KEY) == [], label
        states.append(keyed_states(raw, KEY, COLUMNS))
        assert scd2_actual_history(b_rows, KEY, COLUMNS) == scd2_expected_history(states)
        expected_d = [{**r, "b_amount": r["amount"]} for r in raw]
        assert_same_rows(
            expected_d, table_rows(spark, f"{t}.t_d"), [*COLUMNS, "b_amount"], label=label
        )

        for name in ("t_a", "t_b", "t_c", "t_d"):
            ops = operations_after(spark, f"{t}.{name}", before[name])
            assert len(data_commits(ops)) == 1, (label, name, ops)

        record_evidence(
            "diamond_trials",
            {
                "trial": trial,
                "source_version": v,
                "t_a_version": t_a_version,
                "threads": {f: runs[f][0].thread for f in "ABCD"},
                "wave_gaps_ok": True,
                "run_seconds": round(outcome.seconds, 1),
            },
        )
