"""DataQualityManager API: run_type handling (C14) and which table a check reads (C17).

Contract:
- docs/API_REFERENCE.md "DataQualityManager": `run(run_type: str = "PRE_LOAD")` "Runs
  every check group of the given run_type (PRE_LOAD or POST_LOAD) and returns one result
  per check".
- docs/CONFIGURATION.md "source and target": "`catalog` (optional), `namespace` (list of
  parts) and `name` identify the table"; "data_quality_checks": "Each group runs its
  checks on one column of the feed's source (PRE_LOAD ...) or of its target (POST_LOAD)".
- docs/CONFIGURATION.md "[DEFAULT]": `environment` is "Free text, for example dev, prod"
  (nothing says a value changes which table is checked).

The second catalog is Spark's JDBC table catalog over in-memory Derby (the only non-
session catalog available here): one namespace/table name exists in both catalogs, with
different rows, so the oracle can tell which table a check read.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_qa_dq_support import (
    DQProject,
    DQSpy,
    assert_result,
    by_group,
    capture,
    check,
    failing_null,
    group,
    jdbc_catalog,
    table_exists,
)
from hf_qa_helpers import World, feed_yaml, snapshot, table_rows

from handuflow.data_quality import DataQualityError
from handuflow.orchestrator.run_result import RunStage

# ------------------------------------------------------------------------------ C14


@pytest.mark.parametrize("run_type", ["pre_load", "PRE-LOAD", "BOGUS"])
def test_unknown_run_type_is_not_reported_as_no_failures(
    run_type: str, world: World, project: DQProject
) -> None:
    """Regression for QA defect C14 (fixed). API_REFERENCE: run(run_type) runs the groups of "the given run_type
    (PRE_LOAD or POST_LOAD)". Any other value is outside the contract; invariant, not
    stated in docs: the caller must not get "no results" (= nothing failed) while a
    PRE_LOAD group that fails exists. Expected: an error, or the failing result.
    """
    world.create_source("id INT, name STRING", [(1, "a"), (None, "b"), (3, "c")])
    project.add_feed(
        "f.yml",
        feed_yaml(
            "dq_rt",
            "FULL_LOAD",
            (world.source_db, "src"),
            (world.target_db, "tgt"),
            checks=[group("ids", "id", [check("null_check")])],
        ),
    )
    documented = by_group(project.run_checks(world.spark, "PRE_LOAD"))
    assert documented["ids"].is_passed is False  # the group exists and fails

    outcome = capture(lambda: project.run_checks(world.spark, run_type))

    assert outcome.error is not None or any(not r.is_passed for r in outcome.value), (
        f"run({run_type!r}) {outcome.describe()}: a failing PRE_LOAD group was reported "
        "as no failures"
    )


# ------------------------------------------------------------------------------ C17


def _lake_table(world: World, catalog: str, rows_sql: str | None) -> str:
    """Create <catalog>.<source_db>.orders in the JDBC catalog (optionally with rows)."""
    namespace = world.source_db
    world.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
    if rows_sql is None:
        return f"{catalog}.{namespace}.orders"
    world.sql(f"CREATE TABLE {catalog}.{namespace}.orders (id INT, name STRING)")
    world.sql(f"INSERT INTO {catalog}.{namespace}.orders VALUES {rows_sql}")
    return f"{catalog}.{namespace}.orders"


def _lake_feed(world: World, catalog: str, groups: list[dict], name: str = "orders") -> dict:
    feed = feed_yaml(
        "lake_orders",
        "FULL_LOAD",
        (world.source_db, name),
        (world.target_db, "tgt"),
        checks=groups,
    )
    feed["source"].update(catalog=catalog, format="jdbc")
    return feed


@pytest.mark.parametrize("environment", ["qa", "local"])
def test_pre_load_check_counts_the_rows_the_loader_loads(
    environment: str, world: World, tmp_path: Path, dq_spy: DQSpy
) -> None:
    """Regression for QA defect C17 (fixed) (environment 'local'). CONFIGURATION.md: PRE_LOAD groups run "on one
    column of the feed's source"; catalog + namespace + name identify that table.

    The feed's source is <lake>.<db>.orders (3 rows, 1 NULL id). A same-named table
    spark_catalog.<db>.orders (2 rows, no NULL) also exists. With threshold 0.5 the
    check passes either way and the load runs; the PRE_LOAD result must describe the
    rows the loader read: total = rows loaded into the target, failed = their NULL ids.
    """
    with jdbc_catalog(world.spark) as lake:
        lake_table = _lake_table(world, lake, "(1, 'a'), (NULL, 'b'), (3, 'c')")
        world.create_source("id INT, name STRING", [(10, "x"), (11, "y")], name="orders")
        project = DQProject(tmp_path / "p", staging_db=world.staging_db, environment=environment)
        project.add_feed(
            "f.yml",
            _lake_feed(world, lake, [group("ids", "id", [check("null_check", threshold=0.5)])]),
        )
        lake_rows = table_rows(world.spark, lake_table)

        result = project.run(world.spark)

    assert (result.success, result.stage) == (True, RunStage.COMPLETED), result
    loaded = table_rows(world.spark, world.tgt())
    assert sorted((r["id"], r["name"]) for r in loaded if r["id"] is not None) == [
        (1, "a"),
        (3, "c"),
    ], "QA setup: the loader must have read the lake table"
    assert len(loaded) == len(lake_rows) == 3
    (pre,) = dq_spy.results("PRE_LOAD")
    assert_result(
        pre,
        total=len(loaded),
        failed=failing_null(r["id"] for r in loaded),
        threshold=0.5,
        label=f"environment={environment}",
    )


@pytest.mark.parametrize("environment", ["qa", "local"])
def test_pre_load_check_on_the_feed_source_stops_a_bad_load(
    environment: str, world: World, tmp_path: Path, dq_spy: DQSpy
) -> None:
    """Regression for QA defect C17 (fixed) (environment 'local'). README: "A failed PRE_LOAD check stops the run
    before any load"; ARCHITECTURE.md step 3: any failed check -> RunResult(success=False,
    stage=PRE_LOAD_CHECKS).

    The feed's source <lake>.<db>.orders has a NULL id; a NULL-free table with the same
    namespace and name exists in the session catalog. The null_check (no threshold) on the
    feed's source fails, so nothing may be loaded.
    """
    with jdbc_catalog(world.spark) as lake:
        _lake_table(world, lake, "(1, 'a'), (NULL, 'b'), (3, 'c')")
        world.create_source("id INT, name STRING", [(10, "x"), (11, "y")], name="orders")
        project = DQProject(tmp_path / "p", staging_db=world.staging_db, environment=environment)
        project.add_feed(
            "f.yml", _lake_feed(world, lake, [group("ids", "id", [check("null_check")])])
        )

        result = project.run(world.spark)

    loaded = table_rows(world.spark, world.tgt()) if table_exists(world.spark, world.tgt()) else []
    assert (result.success, result.stage) == (False, RunStage.PRE_LOAD_CHECKS), (
        f"{result}; PRE_LOAD results {dq_spy.calls}; NULL ids loaded: "
        f"{[r for r in loaded if r['id'] is None]}"
    )
    assert loaded == []


@pytest.mark.parametrize("environment", ["qa", "local"])
def test_missing_source_is_not_replaced_by_a_same_named_table_in_another_catalog(
    environment: str, world: World, project: DQProject
) -> None:
    """Regression for QA defect C17 (fixed). CONFIGURATION.md: catalog, namespace and name identify the table;
    ERROR_CODES.md HF-DATA-QUALITY-010 TABLE_NOT_FOUND "The requested table was not found."

    The feed's source <lake>.<db>.orders does not exist (the namespace does); the session
    catalog has <db>.orders. The PRE_LOAD check must report TABLE_NOT_FOUND, not check the
    other catalog's table (the loader would fail with SOURCE_NOT_FOUND after the check).
    """
    with jdbc_catalog(world.spark) as lake:
        _lake_table(world, lake, None)
        world.create_source("id INT, name STRING", [(10, "x"), (None, "y")], name="orders")
        project.environment = environment
        project.add_feed(
            "f.yml", _lake_feed(world, lake, [group("ids", "id", [check("null_check")])])
        )

        outcome = capture(lambda: project.run_checks(world.spark))

    assert isinstance(outcome.error, DataQualityError), (
        f"environment={environment}: run('PRE_LOAD') {outcome.describe()[:300]}"
    )
    assert outcome.error.code == "HF-DATA-QUALITY-010"


@pytest.mark.parametrize("with_catalog", [False, True], ids=["no_catalog", "lake_catalog"])
def test_multi_level_namespace_is_not_truncated_to_its_last_part(
    with_catalog: bool, world: World, project: DQProject
) -> None:
    """Regression for QA defect C17 (fixed). CONFIGURATION.md: "namespace (list of parts)" and name identify the
    table. A source with namespace [<src_db>, <tgt_db>] is <src_db>.<tgt_db>.orders (with
    or without a catalog); it does not exist. The session catalog has <tgt_db>.orders.
    The check must report TABLE_NOT_FOUND (HF-DATA-QUALITY-010) instead of checking
    <tgt_db>.orders, which is a different table.
    """
    world.sql(f"CREATE DATABASE IF NOT EXISTS {world.target_db}")
    world.sql(f"CREATE TABLE {world.target_db}.orders (id INT, name STRING) USING DELTA")
    world.sql(f"INSERT INTO {world.target_db}.orders VALUES (10, 'x'), (NULL, 'y')")
    groups = [group("ids", "id", [check("null_check")])]

    def run_with(catalog: str | None) -> object:
        feed = feed_yaml(
            "multi_ns",
            "FULL_LOAD",
            (world.source_db, "orders"),
            (world.staging_db, "tgt"),
            checks=groups,
        )
        feed["source"]["namespace"] = [world.source_db, world.target_db]
        feed["source"]["catalog"] = catalog
        if catalog is not None:
            feed["source"]["format"] = "jdbc"
        project.add_feed("f.yml", feed)
        return capture(lambda: project.run_checks(world.spark))

    if with_catalog:
        with jdbc_catalog(world.spark) as lake:
            outcome = run_with(lake)
    else:
        outcome = run_with(None)

    assert isinstance(outcome.error, DataQualityError), outcome.describe()[:300]
    assert outcome.error.code == "HF-DATA-QUALITY-010"


_SPELLINGS = {
    "no_catalog": {"catalog": None},
    "spark_catalog": {"catalog": "spark_catalog"},
    "upper_catalog": {"catalog": "SPARK_CATALOG"},
    "padded_catalog_string_namespace": {"catalog": " spark_catalog ", "namespace": "STRING_NS"},
    "upper_table_name": {"catalog": "spark_catalog", "name": "SRC"},
}


@pytest.mark.parametrize("environment", ["qa", "local"])
@pytest.mark.parametrize("spelling", sorted(_SPELLINGS))
def test_session_catalog_spellings_check_the_feed_source(
    spelling: str, environment: str, world: World, project: DQProject
) -> None:
    """CONFIGURATION.md "source and target": catalog optional, namespace a list of parts
    (a single string is one part, address.py), identifiers compared case-insensitively.
    Every spelling of the same session-catalog table must make the PRE_LOAD check read
    that table: total and failing rows equal the source snapshot's.
    QA-REFUTES C17 for session-catalog spellings.
    """
    world.create_source("id INT, name STRING", [(1, "a"), (None, "b"), (3, None), (4, "d")])
    feed = feed_yaml(
        "spell",
        "FULL_LOAD",
        (world.source_db, "src"),
        (world.target_db, "tgt"),
        checks=[group("ids", "id", [check("null_check", threshold=0.5)])],
    )
    overrides = dict(_SPELLINGS[spelling])
    if overrides.get("namespace") == "STRING_NS":
        overrides["namespace"] = world.source_db
    feed["source"].update(overrides)
    project.environment = environment
    project.add_feed("f.yml", feed)

    results = by_group(project.run_checks(world.spark))

    source = snapshot(world.spark, world.src())
    assert_result(
        results["ids"],
        total=len(source),
        failed=failing_null(r["id"] for r in source),
        threshold=0.5,
        table_contains=world.source_db.lower(),
    )
