"""FULL_LOAD version pinning (step 1 of the standard load sequence), custom_selection SQL
(through a real project and Orchestrator.run()), and reloads on metadata-only source commits."""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_qa_full_helpers import (  # noqa: F401 - hf_qa_full_fast_listing is an autouse fixture
    FULL,
    P_LOAD_TYPE,
    P_SOURCE_TABLE_ID,
    P_SOURCE_VERSION,
    data_change_versions,
    delta_log,
    fingerprint,
    handuflow_properties,
    hf_qa_full_fast_listing,
    table_id,
)
from hf_qa_helpers import (
    Project,
    World,
    assert_same_rows,
    feed_yaml,
    latest_version,
    snapshot,
    table_rows,
)

from handuflow.data_flow_manager.load_strategy.full_load import FullLoadStrategy

SCHEMA = "id INT, name STRING, amount INT"
COLUMNS = ["id", "name", "amount"]
ROWS = [(1, "a", 10), (2, "b", 20), (3, "c", 30), (4, "d", 40)]


def _project(world: World, tmp_path: Path, sql: str, name: str = "project") -> Project:
    project = Project(tmp_path / name, staging_db=world.staging_db)
    project.add_feed(
        "full/selection.yml",
        feed_yaml(
            "sel_feed",
            FULL,
            (world.source_db, "src"),
            (world.target_db, "tgt"),
            custom_selection={"enabled": True, "sql_file": "sql/selection.sql"},
        ),
    )
    project.files["sql/selection.sql"] = sql
    return project


def test_source_commits_after_the_pin_are_not_loaded(world: World, monkeypatch) -> None:
    """docs/load-types.md step 1: "Read the source's latest Delta version V once. Every read
    of the source in this load uses V (versionAsOf V ...). Changes committed while the load
    runs are picked up by the next run." Two commits land inside the load: one after V is
    pinned and before the source is read, one right before staging is written. The target
    equals the snapshot at V, records V, and the next run reloads both commits."""
    spark = world.spark
    world.create_source(SCHEMA, ROWS)
    pinned = latest_version(spark, world.src())

    original_read = FullLoadStrategy._read_source_table
    original_stage = FullLoadStrategy._write_staging
    late: list[str] = []

    def commit_then_read(self, version=None):
        if "before-read" not in late:
            late.append("before-read")
            world.insert(SCHEMA, [(100, "late-before-read", 1)])
        return original_read(self, version)

    def commit_then_stage(self, frame):
        if "before-staging" not in late:
            late.append("before-staging")
            world.insert(SCHEMA, [(101, "late-before-staging", 2)])
        return original_stage(self, frame)

    monkeypatch.setattr(FullLoadStrategy, "_read_source_table", commit_then_read)
    monkeypatch.setattr(FullLoadStrategy, "_write_staging", commit_then_stage)

    result = world.load(FULL, run_id="pinned")

    assert late == ["before-read", "before-staging"]
    assert latest_version(spark, world.src()) == pinned + 2
    expected = snapshot(spark, world.src(), pinned)
    target = table_rows(spark, world.tgt())
    assert_same_rows(expected, target, COLUMNS, label="target vs snapshot at the pinned V")
    assert result.source_version == pinned
    assert result.records_read == result.records_written == len(expected)
    assert {r["__x_source_version"] for r in target} == {pinned}
    assert handuflow_properties(spark, world.tgt())[P_SOURCE_VERSION] == str(pinned)

    monkeypatch.undo()
    next_run = world.load(FULL, run_id="next")
    assert next_run.load_mode == "RELOAD"
    assert next_run.source_version == pinned + 2
    assert_same_rows(
        snapshot(spark, world.src(), pinned + 2), table_rows(spark, world.tgt()), COLUMNS
    )


def test_custom_selection_sql_result_is_loaded_with_its_metadata(
    world: World, tmp_path: Path
) -> None:
    """docs/CONFIGURATION.md custom_selection: "The SQL file's query replaces reading the
    source table. A relative path is relative to the project directory. FULL_LOAD only."
    Oracle: the same filter and projection in Python over the source snapshot at V. The
    target has the query's columns, __x_run_id = the RunResult's run id (docs/API_REFERENCE
    "run_id: UUID4 of the run"), __x_source_version = V, and the properties of the declared
    source; an unchanged re-run writes nothing."""
    spark = world.spark
    world.create_source(SCHEMA, ROWS + [(5, None, 50), (6, "f", None)])
    version = latest_version(spark, world.src())
    sql = (
        f"-- selection for the QA feed\nSELECT id, upper(name) AS name_u, amount * 2 AS amount2\n"
        f"FROM {world.src()}\nWHERE amount >= 20;\n"
    )
    project = _project(world, tmp_path, sql)

    run = project.run(spark)

    assert run.success is True, run
    expected = [
        {
            "id": r["id"],
            "name_u": None if r["name"] is None else r["name"].upper(),
            "amount2": r["amount"] * 2,
        }
        for r in snapshot(spark, world.src(), version)
        if r["amount"] is not None and r["amount"] >= 20
    ]
    target = table_rows(spark, world.tgt())
    assert sorted(c for c in spark.table(world.tgt()).columns if not c.startswith("__x_")) == [
        "amount2",
        "id",
        "name_u",
    ]
    assert_same_rows(expected, target, ["id", "name_u", "amount2"])
    assert {r["__x_run_id"] for r in target} == {run.run_id}
    assert {r["__x_source_version"] for r in target} == {version}
    assert {r["__x_load_type"] for r in target} == {FULL}
    assert handuflow_properties(spark, world.tgt()) == {
        P_LOAD_TYPE: FULL,
        P_SOURCE_VERSION: str(version),
        P_SOURCE_TABLE_ID: table_id(spark, world.src()),
    }

    before = fingerprint(spark, world.tgt())
    second = project.run(spark)
    assert second.success is True
    assert fingerprint(spark, world.tgt()) == before


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="C40 (open by the owner's decision of 2026-12-24): custom_selection SQL reads the latest version",
)
def test_custom_selection_reads_the_pinned_source_version(
    world: World, tmp_path: Path, monkeypatch
) -> None:
    """QA-DEFECT C40. docs/load-types.md step 1: "Every read of the source in this load uses
    V"; step 7 records handuflow.sourceVersion = V; "__x_source_version | Source commit
    version the row came from (V for snapshot rows)". With custom_selection, a source commit
    that lands after V is pinned (here: right before staging is written) must not be loaded:
    the target must equal the SQL evaluated on the snapshot at V, which is the version it
    records."""
    spark = world.spark
    world.create_source(SCHEMA, ROWS)
    pinned = latest_version(spark, world.src())
    project = _project(world, tmp_path, f"SELECT id, name FROM {world.src()} WHERE id <> 0")

    original_stage = FullLoadStrategy._write_staging
    late: list[int] = []

    def commit_then_stage(self, frame):
        if not late:
            late.append(1)
            world.insert(SCHEMA, [(99, "late-commit", 9)])
        return original_stage(self, frame)

    monkeypatch.setattr(FullLoadStrategy, "_write_staging", commit_then_stage)

    run = project.run(spark)

    assert run.success is True, run
    assert late == [1]
    assert latest_version(spark, world.src()) == pinned + 1
    assert handuflow_properties(spark, world.tgt())[P_SOURCE_VERSION] == str(pinned)
    expected = [
        {"id": r["id"], "name": r["name"]}
        for r in snapshot(spark, world.src(), pinned)
        if r["id"] != 0
    ]
    target = table_rows(spark, world.tgt())
    assert {r["__x_source_version"] for r in target} == {pinned}
    assert_same_rows(expected, target, ["id", "name"], label="custom selection vs snapshot at V")


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="C40 (open by the owner's decision of 2026-12-24): only the declared source triggers a load",
)
def test_custom_selection_target_follows_a_change_of_a_joined_table(
    world: World, tmp_path: Path
) -> None:
    """QA-DEFECT C40. docs/load-types.md "FULL_LOAD | An exact copy of the source";
    docs/CONFIGURATION.md "The SQL file's query replaces reading the source table".
    Invariant, not stated in docs for multi-table SQL: after every successful run the
    target holds the custom selection's result. The SQL joins the declared source with a
    second table; only the second table changes; the next successful run must not keep
    the old joined values (it may reload, or refuse, but not report success with a stale
    target)."""
    spark = world.spark
    world.create_source("id INT, name STRING", [(1, "a"), (2, "b"), (3, "c")])
    dim = world.create_source("id INT, region STRING", [(1, "EMEA"), (2, "APAC")], name="dim")
    sql = f"SELECT s.id, s.name, d.region FROM {world.src()} s LEFT JOIN {dim} d ON s.id = d.id"
    project = _project(world, tmp_path, sql)

    def expected() -> list[dict]:
        regions = {r["id"]: r["region"] for r in snapshot(spark, dim)}
        return [
            {"id": r["id"], "name": r["name"], "region": regions.get(r["id"])}
            for r in snapshot(spark, world.src())
        ]

    first = project.run(spark)
    assert first.success is True, first
    assert_same_rows(expected(), table_rows(spark, world.tgt()), ["id", "name", "region"])

    world.sql(f"UPDATE {dim} SET region = 'EMEA-NEW' WHERE id = 1")
    world.insert("id INT, region STRING", [(3, "AMER")], name="dim")

    second = project.run(spark)

    assert second.success is True, second
    assert_same_rows(
        expected(),
        table_rows(spark, world.tgt()),
        ["id", "name", "region"],
        label="target after the joined table changed",
    )


def test_metadata_only_source_commits_reload_identical_rows(world: World) -> None:
    """QA-REFUTES C48 (FULL_LOAD side). docs/load-types.md: FULL_LOAD finds changes as "The
    whole source, whenever its version changed" and step 4 "L < V ... FULL_LOAD reloads the
    snapshot at V". An OPTIMIZE (no data change) and a SET TBLPROPERTIES on the source move
    V, so the documented behaviour is a RELOAD in one overwrite commit, with the same
    business rows. The downstream re-append is documented under APPEND_LOAD ("An overwrite
    of the source shows up as a delete of every old row and an insert of every new row").
    """
    spark = world.spark
    world.create_source(SCHEMA, ROWS[:2])
    world.insert(SCHEMA, ROWS[2:3])
    world.insert(SCHEMA, ROWS[3:])
    world.load(FULL, run_id="before")
    rows_before = table_rows(spark, world.tgt())
    v_before = latest_version(spark, world.src())

    world.sql(f"OPTIMIZE {world.src()}")
    world.sql(f"ALTER TABLE {world.src()} SET TBLPROPERTIES ('qa.note' = 'metadata only')")
    v_after = latest_version(spark, world.src())
    assert v_after == v_before + 2
    source_commits = delta_log(spark, world.src())
    assert [v for v in data_change_versions(source_commits) if v > v_before] == []

    before_target = max(delta_log(spark, world.tgt()))
    result = world.load(FULL, run_id="after")

    assert result.load_mode == "RELOAD"
    assert result.source_version == v_after
    assert_same_rows(rows_before, table_rows(spark, world.tgt()), COLUMNS + ["__x_row_hash"])
    assert_same_rows(snapshot(spark, world.src(), v_after), table_rows(spark, world.tgt()), COLUMNS)
    commits = delta_log(spark, world.tgt())
    assert len([v for v in data_change_versions(commits) if v > before_target]) == 1
    assert {r["__x_source_version"] for r in table_rows(spark, world.tgt())} == {v_after}
