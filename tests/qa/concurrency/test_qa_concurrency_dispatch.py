"""Dispatch semantics through Orchestrator.run(): strategy results, Spark thread state,
undeclared dependencies, staging-name collisions, the public result API and DQ gating.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import random
import threading
from pathlib import Path

import pytest
from hf_qa_concurrency_harness import (
    BUSINESS_SCHEMA,
    COLUMNS,
    SCHEMA,
    Source,
    check_copy_target,
    feed_of,
    read_logs,
    record_evidence,
    run_project,
    table_exists,
    wait,
    wrap_method,
)
from hf_qa_helpers import (
    Project,
    World,
    assert_same_rows,
    close_logger,
    feed_yaml,
    snapshot,
    table_property,
    table_rows,
)
from pyspark.sql import SparkSession

from handuflow import Orchestrator, RunResult, SystemConfigurator
from handuflow.data_flow_manager.dataclass.load_result import LoadResult
from handuflow.data_flow_manager.exceptions import LoadExecutionError
from handuflow.data_flow_manager.load_manager import LoadManager
from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.data_flow_manager.load_strategy.base import LoadStrategy
from handuflow.data_flow_manager.load_strategy.full_load import FullLoadStrategy
from handuflow.dataclasses.address import Address
from handuflow.dataclasses.staging_layer import StagingLayerConfiguration


def _pre_load_check(feed_id: str) -> list[dict]:
    return [
        {
            "check_group_identifier": f"{feed_id}_src_ids",
            "description": "source ids are present",
            "run_type": "PRE_LOAD",
            "column": "id",
            "checks": [{"name": "null_check"}],
        }
    ]


# ------------------------------------------------------------------------------ C53


def test_a_strategy_that_returns_no_load_result_does_not_count_as_a_successful_load(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for QA defect C53 (fixed).

    docs/API_REFERENCE.md lower-level API: "Strategy(load_manifest, context).execute()
    -> LoadResult loads one feed"; docs/ARCHITECTURE.md "Load strategies": "6. Return a
    LoadResult with row counts, versions and the load mode"; "Extension points": load
    types are registered in STRATEGIES. CONFIGURATION.md depends_on: "feeds that must
    finish before this feed loads".

    A strategy (here a registered FULL_LOAD strategy with a bug) returns None for feed A
    without loading anything. Correct behaviour: the dispatcher cannot know the load
    happened, so A is not a success: the run fails (HF-DISPATCH-002 or a failed
    RunResult) and B, which depends on A, does not run. Today the dispatcher logs a
    WARNING, counts A as successful, runs B and the run ends COMPLETED.
    """

    class BrokenFullLoad(FullLoadStrategy):
        def execute(self) -> LoadResult:  # type: ignore[override]
            if feed_of(self) == "A":
                return None  # type: ignore[return-value]
            return super().execute()

    monkeypatch.setitem(STRATEGIES, "FULL_LOAD", BrokenFullLoad)
    rng = random.Random(53)
    Source(world, "s1", rng).create()
    Source(world, "s2", rng).create()
    s, t = world.source_db, world.target_db
    project = Project(tmp_path / "c53", staging_db=world.staging_db)
    project.add_feed(
        "a.yml", feed_yaml("A", "FULL_LOAD", (s, "s1"), (t, "t_a"), checks=_pre_load_check("A"))
    )
    project.add_feed("b.yml", feed_yaml("B", "FULL_LOAD", (s, "s2"), (t, "t_b"), depends_on=["A"]))
    outcome = run_project(world.spark, project)
    text = read_logs(project)
    record_evidence(
        "dispatch_non_load_result",
        {
            "result": repr(outcome.result),
            "error": repr(outcome.error),
            "t_a_exists": table_exists(world.spark, world.tgt("t_a")),
            "t_b_exists": table_exists(world.spark, world.tgt("t_b")),
            "warning_lines": [x for x in text.splitlines() if "not a LoadResult" in x],
        },
    )
    assert not table_exists(world.spark, world.tgt("t_a"))  # A really loaded nothing
    assert not outcome.success, f"the run reported success although A never loaded: {outcome}"
    assert not table_exists(world.spark, world.tgt("t_b")), "B ran on top of a failed load"


# ------------------------------------------------------------------------------ C54


def test_parallel_feeds_run_with_the_callers_spark_local_properties(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for QA defect C54 (fixed).

    docs/ARCHITECTURE.md: "Feeds in the same wave share one SparkSession and run in
    parallel threads"; handu-flow "runs inside your Spark driver process and uses the
    SparkSession you pass in". Invariant, not stated in docs: every feed's Spark jobs
    run with the caller's thread-local Spark properties (scheduler pool, job group used
    to cancel a notebook cell or a job, job description), whether its wave is parallel
    or not. PySpark only carries them into a new thread through
    pyspark.InheritableThread / inheritable_thread_target.

    The caller sets spark.scheduler.pool, a job group and a custom property, then runs a
    project with two independent feeds (one parallel wave) and a dependent feed (a
    one-feed wave). Each feed records what it sees in its own thread.
    """

    spark = world.spark
    sc = spark.sparkContext
    rng = random.Random(54)
    for name in ("s1", "s2"):
        Source(world, name, rng).create()
    s, t = world.source_db, world.target_db
    project = Project(tmp_path / "c54", staging_db=world.staging_db)
    project.add_feed("p1.yml", feed_yaml("P1", "FULL_LOAD", (s, "s1"), (t, "t_p1")))
    project.add_feed("p2.yml", feed_yaml("P2", "FULL_LOAD", (s, "s2"), (t, "t_p2")))
    project.add_feed("q.yml", feed_yaml("Q", "FULL_LOAD", (s, "s1"), (t, "t_q"), depends_on=["P1"]))
    keys = ("spark.scheduler.pool", "spark.jobGroup.id", "hfqa.caller")
    seen: dict[str, dict[str, str | None]] = {}

    def look(feed: str, _strategy: object, _args: tuple) -> None:
        seen[feed] = {
            "thread": threading.current_thread().name,
            **{key: sc.getLocalProperty(key) for key in keys},
        }

    wrap_method(monkeypatch, FullLoadStrategy, "execute", before=look)
    sc.setLocalProperty("spark.scheduler.pool", "hfqa_pool")
    sc.setJobGroup("hfqa-group", "QA caller job group")
    sc.setLocalProperty("hfqa.caller", "test thread")
    try:
        outcome = run_project(spark, project)
    finally:
        for key in (*keys, "spark.job.description", "spark.job.interruptOnCancel"):
            sc.setLocalProperty(key, None)  # type: ignore[arg-type]
    assert outcome.success, (outcome.result, repr(outcome.error))
    record_evidence("dispatch_local_properties", {"seen": seen})
    expected = {"spark.scheduler.pool": "hfqa_pool", "spark.jobGroup.id": "hfqa-group"}
    expected["hfqa.caller"] = "test thread"
    assert seen["Q"]["thread"] == "MainThread" and seen["P1"]["thread"] != seen["P2"]["thread"]
    lost = {
        feed: {k: v for k, v in values.items() if k in expected and v != expected[k]}
        for feed, values in seen.items()
    }
    lost = {feed: values for feed, values in lost.items() if values}
    assert not lost, f"feeds that ran without the caller's Spark local properties: {lost}"


# ------------------------------------------------------------------------------ C55


def test_undeclared_dependency_runs_in_parallel_and_depends_on_orders_it(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pins documented behaviour; QA review C55: not a defect, see verifier reasoning.

    docs/CONFIGURATION.md: "depends_on | no | List of unique_identifiers that must finish
    before this feed loads"; docs/ARCHITECTURE.md "5. Plan: LoadPlanner orders feeds by
    depends_on into waves"; README: feeds in the same wave load in parallel threads.
    Ordering comes only from depends_on; a feed that reads another feed's target must
    declare it (inferring or warning about the dependency is a P3 enhancement).

    B (FULL_LOAD) reads A's target. Run 1 without depends_on: oracle - both feeds are
    planned into one parallel root wave (run forced A-then-B so B's source exists). Run 2
    with ``depends_on: [A]`` after a source change, with A slowed down: oracle - B is
    planned into wave 1 after A, and t_b equals the source snapshot at this run's V
    (independent read with versionAsOf), whatever the thread timing.
    """

    import time

    spark = world.spark
    source = Source(world, "s", random.Random(55)).create()
    s, t = world.source_db, world.target_db
    project = Project(tmp_path / "c55", staging_db=world.staging_db)
    project.add_feed("a.yml", feed_yaml("A", "FULL_LOAD", (s, "s"), (t, "t_a")))
    b_args = ("B", "FULL_LOAD", (t, "t_a"), (t, "t_b"))
    project.add_feed("b.yml", feed_yaml(*b_args, enforce_schema=BUSINESS_SCHEMA))
    order: dict = {}

    def before(feed: str, _strategy: object, _args: tuple) -> None:
        if order.get("slow") == feed:
            time.sleep(2)
        if feed == order.get("second"):
            wait(order["done"], f"{order['first']} to finish")

    def after(feed: str, _strategy: object, _result: object) -> None:
        if feed == order.get("first"):
            order["done"].set()

    def t_b_is_source_at(version: int) -> bool:
        return sorted((r["id"], r["amount"]) for r in table_rows(spark, f"{t}.t_b")) == sorted(
            (r["id"], r["amount"]) for r in snapshot(spark, source.table, version)
        )

    wrap_method(monkeypatch, FullLoadStrategy, "execute", before=before, after=after)

    order.update(first="A", second="B", done=threading.Event())
    v1 = source.version()
    first = run_project(spark, project)
    assert first.success, (first.error, first.result)
    text = read_logs(project)
    assert "[wave 0]  (2 feeds, parallel)  roots" in text, text
    assert "[wave 1]" not in text
    assert t_b_is_source_at(v1)

    project.add_feed("b.yml", feed_yaml(*b_args, depends_on=["A"], enforce_schema=BUSINESS_SCHEMA))
    order.clear()
    order["slow"] = "A"
    source.mutate()
    v2 = source.version()
    assert v2 > v1
    second = run_project(spark, project)
    assert second.success, (second.error, second.result)
    text = read_logs(project)
    assert "[wave 1]  (1 feed, sequential)  after: A" in text, text
    assert t_b_is_source_at(v2), "B did not load A's output of this run"


# ------------------------------------------------------------------------------ C56


def _token(catalog: str | None, namespace: str) -> tuple[str, str]:
    """Independent restatement of the documented staging name parts: the readable
    namespace and the 8-hex-digit hash (CONFIGURATION.md [STAGING_LAYER])."""

    digest = hashlib.sha256(json.dumps([catalog, [namespace]]).encode("utf-8")).hexdigest()[:8]
    return namespace.lower(), digest


def _colliding_targets(base: str) -> tuple[tuple[str, str], tuple[str, str]]:
    """Two different (namespace, name) targets whose staging names are equal under
    <prefix><namespace>_<hash>__<name><suffix>."""

    readable_a, hash_a = _token(None, base)
    namespace_b = f"{readable_a}_{hash_a}__x"
    _, hash_b = _token(None, namespace_b)
    return (base, f"x_{hash_b}__b"), (namespace_b, "b")


def test_two_different_targets_never_share_a_staging_table_name() -> None:
    """Regression for QA defect C56 (fixed).

    docs/load-types.md step 5: "The staging table (one per target, named by the staging
    layer settings) is dropped and rewritten with this load's change set". docs/
    CONFIGURATION.md [STAGING_LAYER]: the name is "<table_prefix><target namespace>_
    <hash>__<target name><table_suffix>". Validation only requires targets to differ.

    Two different targets - namespace "sales", table "x_<h2>__b" and namespace
    "sales_<h1>__x", table "b" - are built so that the "__" separator makes their staging
    names equal. Correct behaviour: different targets get different staging tables.
    """

    staging = StagingLayerConfiguration(None, ("stg",), "t_", "_s", "delta")
    (ns_a, name_a), (ns_b, name_b) = _colliding_targets("sales")
    a = Address(None, (ns_a,), name_a, "delta")
    b = Address(None, (ns_b,), name_b, "delta")
    assert a.table_identifier != b.table_identifier
    id_a = staging.get_table_identifier(a.namespace_str, a.name)
    id_b = staging.get_table_identifier(b.namespace_str, b.name)
    record_evidence(
        "staging_collision_names",
        {
            "target_a": a.table_identifier,
            "target_b": b.table_identifier,
            "staging_a": id_a,
            "staging_b": id_b,
        },
    )
    assert id_a != id_b, f"{a.table_identifier} and {b.table_identifier} both stage in {id_a}"


def test_colliding_staging_names_do_not_load_one_feeds_rows_into_another_target(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for QA defect C56 (fixed) (data impact).

    Same documents as above, plus docs/load-types.md "FULL_LOAD": "An exact copy of the
    source" and "6. Load the target from staging, and only from staging".

    Feeds X and Y (FULL_LOAD, same schema, different sources and different targets whose
    staging names collide, see above) pass validation and run in one parallel wave.
    Interleaving (Events in LoadStrategy._write_staging): X writes its staging table;
    Y drops and rewrites "its" staging table - the same one - and waits; X loads its
    target from staging. Correct behaviour: the run succeeds and X's target equals X's
    source, Y's target equals Y's source.
    """

    spark = world.spark
    (ns_x, name_x), (ns_y, name_y) = _colliding_targets(world.target_db)
    world.create_source(SCHEMA, [(i, f"x{i}", i) for i in range(1, 6)], name="sx")
    world.create_source(SCHEMA, [(i, f"y{i}", i * 10) for i in range(100, 104)], name="sy")
    project = Project(tmp_path / "c56", staging_db=world.staging_db)
    project.add_feed("x.yml", feed_yaml("X", "FULL_LOAD", (world.source_db, "sx"), (ns_x, name_x)))
    project.add_feed("y.yml", feed_yaml("Y", "FULL_LOAD", (world.source_db, "sy"), (ns_y, name_y)))
    x_staged, y_staged, x_done = threading.Event(), threading.Event(), threading.Event()
    original_write = LoadStrategy._write_staging

    def write_staging(self, frame):  # noqa: ANN001, ANN202 - strategy method
        if feed_of(self) == "X":
            staged = original_write(self, frame)
            x_staged.set()
            wait(y_staged, "Y's staging write")
            return staged
        wait(x_staged, "X's staging write")
        staged = original_write(self, frame)
        y_staged.set()
        wait(x_done, "X's load")
        return staged

    def x_finished(feed: str, _strategy: object, _result: object) -> None:
        if feed == "X":
            x_done.set()

    monkeypatch.setattr(LoadStrategy, "_write_staging", write_staging)
    wrap_method(monkeypatch, FullLoadStrategy, "execute", after=x_finished)
    target_x, target_y = f"{ns_x}.{name_x}", f"{ns_y}.{name_y}"
    try:
        outcome = run_project(spark, project)
        x_done.set()
        staging_tables = [
            r["tableName"] for r in spark.sql(f"SHOW TABLES IN {world.staging_db}").collect()
        ]
        x_rows = table_rows(spark, target_x) if table_exists(spark, target_x) else []
        record_evidence(
            "staging_collision_data",
            {
                "targets": [target_x, target_y],
                "staging_tables": staging_tables,
                "outcome": {"success": outcome.success, "error": repr(outcome.error)},
                "x_target_names": sorted({r["name"] for r in x_rows}),
                "x_target_source_version": table_property(
                    spark, target_x, "handuflow.sourceVersion"
                )
                if x_rows
                else None,
            },
        )
        assert outcome.success, repr(outcome.error)
        assert_same_rows(snapshot(spark, world.src("sx")), x_rows, COLUMNS, label="X target")
        check_copy_target(
            spark,
            target_y,
            world.src("sy"),
            snapshot_version(spark, world.src("sy")),
            COLUMNS,
            "FULL_LOAD",
        )
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {ns_y} CASCADE")


def snapshot_version(spark: SparkSession, table: str) -> int:
    return int(spark.sql(f"DESCRIBE HISTORY {table}").selectExpr("max(version)").first()[0])


# ------------------------------------------------------------------------------ C57


def test_per_feed_load_results_are_reachable_only_through_the_lower_level_api(
    world: World, tmp_path: Path
) -> None:
    """C57 (documentation/API check).

    docs/API_REFERENCE.md "RunResult": fields run_id, success, stage, reason, error_code,
    report_path - no per-feed results; "Lower-level API": "LoadManager ... dispatch_load() -> PlanResult
    for all feeds"; "LoadResult ... counts (records_read, records_inserted,
    records_updated, records_deleted, records_written), source_version, target_version,
    load_mode"; docs/load-types.md "Reference / LoadResult".

    Checks that RunResult is exactly the documented shape (so Orchestrator.run() callers
    cannot get per-feed counts, versions or modes, and cannot tell which feeds
    committed when a wave fails), and that the documented lower-level LoadManager
    returns a correct LoadResult per feed against the oracle.
    """

    assert [f.name for f in dataclasses.fields(RunResult)] == [
        "run_id",
        "success",
        "stage",
        "reason",
        "error_code",  # added with the target lease (C30): the stop's HF code, no feed detail
        "report_path",  # added with the load report: where the file is, no feed detail
        "restore_point_id",  # added with the system restore: an id, no feed detail
    ]
    assert Orchestrator.run.__annotations__["return"] in ("RunResult", RunResult)
    rng = random.Random(57)
    sources = {n: Source(world, n, rng).create(rows=7) for n in ("s1", "s2")}
    project = Project(tmp_path / "c57", staging_db=world.staging_db)
    for feed, src in (("F1", "s1"), ("F2", "s2")):
        project.add_feed(
            f"{feed}.yml",
            feed_yaml(feed, "FULL_LOAD", (world.source_db, src), (world.target_db, f"t_{src}")),
        )
    project.write()
    configurator = SystemConfigurator(str(project.root), world.spark)
    configurator.configure()
    try:
        plan_result = LoadManager(configurator.get_configuration_context()).dispatch_load()
    finally:
        close_logger(project.system_name)
    by_feed = {r.unique_identifier: r for r in plan_result.results}
    assert sorted(by_feed) == ["F1", "F2"]
    for feed, src in (("F1", "s1"), ("F2", "s2")):
        result = by_feed[feed].result
        rows = len(snapshot(world.spark, sources[src].table))
        assert result.success and result.load_mode == "INITIAL", result
        assert result.source_version == sources[src].version()
        assert result.records_read == result.records_inserted == result.records_written == rows
        assert result.target_version == snapshot_version(world.spark, world.tgt(f"t_{src}"))
    record_evidence(
        "api_results",
        {
            "run_result_fields": [f.name for f in dataclasses.fields(RunResult)],
            "load_results": {k: repr(v.result) for k, v in by_feed.items()},
        },
    )


# ------------------------------------------------------------------------------ C23


def test_post_load_checks_run_after_all_waves_so_a_dependent_feed_copies_bad_rows(
    world: World, tmp_path: Path
) -> None:
    """QA-REFUTES C23 (documented design; the data impact is recorded).

    docs/CONFIGURATION.md data_quality_checks: a group runs on the feed's source
    ("PRE_LOAD, before any feed loads") or its target ("POST_LOAD, after all feeds
    loaded"). Orchestrator.run docstring / docs/ARCHITECTURE.md step 8: "loads are not
    undone after a failed post-load check"; "Any failed check -> RunResult(success=False,
    stage=POST_LOAD_CHECKS)".

    A loads a raw source holding a row with a NULL id; A has a POST_LOAD null_check. B
    depends on A and copies A's target. As documented, nothing stops B: both targets hold
    the bad row, and only then do both POST_LOAD checks fail.
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a", 1), (None, "bad", 2), (3, "c", 3)], name="raw")
    t = world.target_db
    project = Project(tmp_path / "c23", staging_db=world.staging_db)
    project.add_feed("a.yml", feed_yaml("A", "FULL_LOAD", (world.source_db, "raw"), (t, "t_a")))
    project.add_feed(
        "b.yml",
        feed_yaml(
            "B",
            "FULL_LOAD",
            (t, "t_a"),
            (t, "t_b"),
            depends_on=["A"],
            enforce_schema=BUSINESS_SCHEMA,
        ),
    )
    outcome = run_project(spark, project)
    assert outcome.error is None, repr(outcome.error)
    result = outcome.result
    assert not result.success and result.stage == "POST_LOAD_CHECKS", result
    assert result.reason == "[2] post-load data quality check(s) failed, the loads are not undone."
    raw = snapshot(spark, world.src("raw"))
    assert_same_rows(raw, table_rows(spark, f"{t}.t_a"), COLUMNS, label="t_a")
    assert_same_rows(raw, table_rows(spark, f"{t}.t_b"), COLUMNS, label="t_b")
    record_evidence(
        "dq_between_waves",
        {
            "result": repr(result),
            "t_b_null_ids": sum(r["id"] is None for r in table_rows(spark, f"{t}.t_b")),
        },
    )


def test_load_execution_error_is_the_documented_dataflow_error() -> None:
    """docs/API_REFERENCE.md / ERROR_CODES.md: a load failure is a DataFlowError with code
    HF-DISPATCH-002 (WAVE_FAILED: "One or more feeds of a load wave failed; later waves
    were not started.")."""

    from handuflow.platform.exceptions import DataFlowError, HanduflowError

    error = LoadExecutionError(failed_results=[], wave=3, feeds=["x"])
    assert isinstance(error, DataFlowError) and isinstance(error, HanduflowError)
    assert error.code == "HF-DISPATCH-002"
    assert error.message == "One or more feeds of a load wave failed; later waves were not started."
    assert error.to_dict()["context"] == {"wave": 3, "feeds": ["x"]}
