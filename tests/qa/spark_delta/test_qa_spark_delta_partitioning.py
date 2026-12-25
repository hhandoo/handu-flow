"""Partitioning: create, change later, case mismatch (C41), and the effect of handu-flow's
own re-partitioning on a downstream APPEND_LOAD (C48).

Oracle: DESCRIBE DETAIL / DESCRIBE HISTORY, Delta table ids, source snapshots by time
travel, and the target's own change feed read directly.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from hf_qa_helpers import (
    Project,
    World,
    assert_same_rows,
    check_scd2_invariants,
    feed_yaml,
    latest_version,
    snapshot,
    table_property,
    table_rows,
)
from hf_qa_spark_delta_helpers import (
    change_feed,
    commits_after,
    detail,
    enforce,
    load_between,
    non_vacuum,
    ops,
)

from handuflow import DataFlowError

SCHEMA = "id INT, region STRING, v STRING"
BUSINESS = ["id", "region", "v"]
ALL_TYPES = ["FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]
INCREMENTAL_TYPES = ["APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]
REWRITE_OPS = {"CREATE OR REPLACE TABLE AS SELECT", "REPLACE TABLE AS SELECT", "WRITE"}


def _check_content(world: World, load_type: str, versions: list[int]) -> None:
    actual = table_rows(world.spark, world.tgt())
    final = snapshot(world.spark, world.src(), versions[-1])
    if load_type in ("FULL_LOAD", "INCREMENTAL_CDC"):
        assert_same_rows(final, actual, BUSINESS, label=load_type)
    elif load_type == "SCD_TYPE_2":
        assert check_scd2_invariants(actual, ["id"]) == []
        assert_same_rows(final, [r for r in actual if r["__x_is_current"]], BUSINESS)
    else:  # insert-only sources in this file
        assert_same_rows(final, actual, BUSINESS, label="APPEND")


@pytest.mark.parametrize("load_type", ["SCD_TYPE_2"])
def test_partition_columns_added_later_repartitions_and_keeps_id_properties_history(
    world: World, load_type: str
) -> None:
    """docs/load-types.md step 8 "Apply partition_columns"; base.py contract: the rewrite
    keeps the Delta table id and the handuflow.* properties (invariant, not stated in
    docs: a re-partitioning must not lose rows, SCD2 history or progress).
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    world.load(load_type)
    table_id = detail(world.spark, world.tgt())["id"]
    rows_before = table_rows(world.spark, world.tgt())
    world.insert(SCHEMA, [(3, "c", "z")])
    v = latest_version(world.spark, world.src())
    world.load(load_type, partition_columns=["region"], run_id="qa-run-2")

    d = detail(world.spark, world.tgt())
    assert d["partitionColumns"] == ["region"]
    assert d["id"] == table_id
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(v)
    assert table_property(world.spark, world.tgt(), "handuflow.loadType") == load_type
    _check_content(world, load_type, [v])
    after = table_rows(world.spark, world.tgt())
    every = [*business_and_meta(rows_before)]
    assert_same_rows(
        every,
        [r for r in after if r["id"] != 3],
        list(every[0].keys()),
        label="rows of the first load survive the rewrite unchanged",
    )
    # A later changed load with the same partitioning does not rewrite again.
    before = latest_version(world.spark, world.tgt())
    world.insert(SCHEMA, [(4, "a", "w")])
    world.load(load_type, partition_columns=["region"], run_id="qa-run-3")
    new_ops = ops(non_vacuum(commits_after(world.spark, world.tgt(), before)))
    assert not set(new_ops) & {"CREATE OR REPLACE TABLE AS SELECT"}, new_ops


def business_and_meta(rows: list[dict]) -> list[dict]:
    return [dict(r) for r in rows]


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "APPEND_LOAD"])
def test_partition_column_case_mismatch_does_not_rewrite_the_target_on_every_load(
    world: World, load_type: str
) -> None:
    """docs/CONFIGURATION.md: "partition_columns ... the target is partitioned by these
    columns"; Spark column names are case-insensitive (spark.sql.caseSensitive=false),
    so ['Region'] names the source column 'region'. docs/load-types.md step 6/7: the
    target is loaded "in a single Delta commit" and later loads add "one ALTER TABLE
    commit right after the data commit". A partitioning that already holds must not be
    rewritten again (invariant): every rewrite is a data-changing overwrite that a
    downstream change-feed consumer sees as delete-all + insert-all.

    Regression for QA defect C41 (fixed). Observed before the fix: even the initial load is a CREATE TABLE AS SELECT followed
    by a CREATE OR REPLACE TABLE AS SELECT rewrite of the same rows.
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    world.load(load_type, partition_columns=["Region"])
    assert detail(world.spark, world.tgt())["partitionColumns"] == ["region"]
    initial_core = ops(non_vacuum(commits_after(world.spark, world.tgt(), -1)))
    world.sql(f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    cdf_from = latest_version(world.spark, world.tgt()) + 1
    before = cdf_from - 1
    world.insert(SCHEMA, [(3, "c", "z")])
    world.load(load_type, partition_columns=["Region"], run_id="qa-run-2")
    new_ops = ops(non_vacuum(commits_after(world.spark, world.tgt(), before)))
    target_changes = change_feed(
        world.spark, world.tgt(), cdf_from, latest_version(world.spark, world.tgt())
    )
    deletes = [c for c in target_changes if c["_change_type"] == "delete"]

    assert initial_core == ["CREATE TABLE AS SELECT"], initial_core
    assert "CREATE OR REPLACE TABLE AS SELECT" not in new_ops, new_ops
    assert deletes == [], f"{len(deletes)} rows deleted+reinserted by a no-op rewrite"


def test_upstream_repartition_does_not_duplicate_a_downstream_append_load(
    world: World,
) -> None:
    """Chain: feed A (INCREMENTAL_CDC raw -> cur, CDF enabled on cur by the user) and feed B
    (APPEND_LOAD cur -> mart, enforce_schema on the business columns). The user adds
    partition_columns to A, and one raw row is updated.

    docs/load-types.md APPEND_LOAD: incremental loads append "the change feed rows with
    _change_type = insert"; "Updates and deletes in the source are ignored by design";
    duplication is documented only for "An overwrite of the source" (a user action).
    Here nobody overwrote cur: A's only data change is an update, so B must append
    nothing (APPEND_LOAD: "Every row ever added to the source").

    Regression for QA defect C48 (fixed). Delta refuses to read the change feed across the
    new partitioning; read in segments, A's rewrite looked like an insert of every row and
    B appended the whole table again. The rewrite commit is marked and B skips it.
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y"), (3, "c", "z")])
    cur = (world.target_db, "cur")
    mart = (world.target_db, "mart")
    business = enforce([("id", "integer"), ("region", "string"), ("v", "string")])
    load_between(world, "INCREMENTAL_CDC", (world.source_db, "src"), cur, feed_id="A")
    world.sql(
        f"ALTER TABLE {world.target_db}.cur SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    )
    load_between(world, "APPEND_LOAD", cur, mart, feed_id="B", enforce_schema=business)
    mart_before = table_rows(world.spark, f"{world.target_db}.mart")

    world.sql(f"UPDATE {world.src()} SET v = 'x2' WHERE id = 1")
    load_between(
        world,
        "INCREMENTAL_CDC",
        (world.source_db, "src"),
        cur,
        feed_id="A",
        run_id="qa-run-2",
        partition_columns=["region"],
    )
    assert detail(world.spark, f"{world.target_db}.cur")["partitionColumns"] == ["region"]
    result = load_between(
        world, "APPEND_LOAD", cur, mart, feed_id="B", run_id="qa-run-2", enforce_schema=business
    )
    mart_after = table_rows(world.spark, f"{world.target_db}.mart")
    assert result.records_inserted == 0, result
    assert_same_rows(mart_before, mart_after, BUSINESS, label="mart after upstream repartition")


def _chain(world: World) -> tuple[tuple[str, str], tuple[str, str], str]:
    """src -> cur (INCREMENTAL_CDC) -> mart (APPEND_LOAD), both loaded once."""

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y"), (3, "c", "z")])
    cur, mart = (world.target_db, "cur"), (world.target_db, "mart")
    load_between(world, "INCREMENTAL_CDC", (world.source_db, "src"), cur, feed_id="A")
    table = ".".join(cur)
    world.sql(f"ALTER TABLE {table} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    _append(world, cur, mart, "qa-run-1")
    return cur, mart, table


def _append(world: World, cur: tuple[str, str], mart: tuple[str, str], run_id: str) -> int:
    business = enforce([("id", "integer"), ("region", "string"), ("v", "string")])
    result = load_between(
        world, "APPEND_LOAD", cur, mart, feed_id="B", run_id=run_id, enforce_schema=business
    )
    return result.records_inserted


@pytest.mark.parametrize("rewrite_first", [False, True], ids=["data_first", "rewrite_first"])
def test_rows_added_around_an_upstream_repartition_are_appended_once(
    world: World, rewrite_first: bool
) -> None:
    """C48: skipping handu-flow's rewrite must not skip real inserts. ``rewrite_first``
    makes the rewrite the first commit of B's range, where Delta reads the range without
    any schema error. Oracle: the rows inserted into src, each exactly once."""

    cur, mart, table = _chain(world)
    raw = (world.source_db, "src")
    world.insert(SCHEMA, [(4, "a", "four")])
    load_between(world, "INCREMENTAL_CDC", raw, cur, feed_id="A", run_id="qa-run-2")
    if rewrite_first:
        assert _append(world, cur, mart, "qa-run-2") == 1
    world.insert(SCHEMA, [(5, "b", "five")])
    before = latest_version(world.spark, table)
    regions = ["region"]
    load_between(
        world, "INCREMENTAL_CDC", raw, cur, feed_id="A", run_id="qa-3", partition_columns=regions
    )
    assert detail(world.spark, table)["partitionColumns"] == regions
    if rewrite_first:
        marked = [
            int(r["version"])
            for r in world.spark.sql(f"DESCRIBE HISTORY {table}").collect()
            if ";step=partitioning" in (r["userMetadata"] or "")
        ]
        assert len(marked) == 1 and marked[0] > before
        # B had loaded up to the commit right before the rewrite.
        world.sql(
            f"ALTER TABLE {'.'.join(mart)} SET TBLPROPERTIES "
            f"('handuflow.sourceVersion' = '{marked[0] - 1}')"
        )
        world.spark.createDataFrame([(5, "b", "five")], SCHEMA).createOrReplaceTempView("five")
        world.sql(
            f"INSERT INTO {'.'.join(mart)} BY NAME SELECT f.*, m.__x_run_id, m.__x_row_hash, "
            f"m.__x_load_type, m.__x_ingestion_date, m.__x_source_version "
            f"FROM five f CROSS JOIN (SELECT * FROM {'.'.join(mart)} WHERE id = 1) m"
        )
        world.spark.catalog.dropTempView("five")
    world.insert(SCHEMA, [(6, "c", "six")])
    load_between(
        world, "INCREMENTAL_CDC", raw, cur, feed_id="A", run_id="qa-4", partition_columns=regions
    )
    assert _append(world, cur, mart, "qa-run-4") == (1 if rewrite_first else 3)
    expected = snapshot(world.spark, world.src())
    assert len(expected) == 6
    assert_same_rows(expected, table_rows(world.spark, ".".join(mart)), BUSINESS, label="mart")


def test_a_repartition_by_someone_else_stops_the_append_load(world: World) -> None:
    """C48: an unmarked re-partitioning cannot be told from new rows. docs/load-types.md
    step 8: the APPEND_LOAD fails with CHANGE_FEED_UNAVAILABLE and appends nothing."""

    cur, mart, table = _chain(world)
    before = table_rows(world.spark, ".".join(mart))
    world.insert(SCHEMA, [(4, "a", "four")])
    load_between(
        world, "INCREMENTAL_CDC", (world.source_db, "src"), cur, feed_id="A", run_id="qa-run-2"
    )
    (
        world.spark.table(table)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("region")
        .saveAsTable(table)
    )
    with pytest.raises(DataFlowError) as caught:
        _append(world, cur, mart, "qa-run-2")
    assert caught.value.code == "HF-LOAD-012"
    assert table_rows(world.spark, ".".join(mart)) == before


def test_an_upstream_repartition_under_the_lease_is_skipped_downstream(
    world: World, tmp_path: Path
) -> None:
    """C48 through the Orchestrator, where the rewrite is a commit fenced by the lease."""

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y"), (3, "c", "z")])
    raw, cur, mart = (world.source_db, "src"), (world.target_db, "cur"), (world.target_db, "mart")
    business = [("id", "integer"), ("region", "string"), ("v", "string")]
    schema = {
        "type": "struct",
        "fields": [{"name": n, "type": t, "nullable": True, "metadata": {}} for n, t in business],
    }
    project = Project(tmp_path / "project", staging_db=world.staging_db)

    def write(**partitioning: Any) -> None:
        project.add_feed(
            "a.yml", feed_yaml("A", "INCREMENTAL_CDC", raw, cur, primary_key="id", **partitioning)
        )
        project.add_feed(
            "b.yml",
            feed_yaml("B", "APPEND_LOAD", cur, mart, depends_on=["A"], enforce_schema=schema),
        )

    world.sql("SET spark.databricks.delta.properties.defaults.enableChangeDataFeed = true")
    try:
        write()
        assert project.run(world.spark).success
        world.insert(SCHEMA, [(4, "a", "four")])
        write(partition_columns=["region"])
        assert project.run(world.spark).success
    finally:
        world.spark.conf.unset("spark.databricks.delta.properties.defaults.enableChangeDataFeed")
    assert detail(world.spark, ".".join(cur))["partitionColumns"] == ["region"]
    marks = [
        r["userMetadata"]
        for r in world.spark.sql(f"DESCRIBE HISTORY {'.'.join(cur)}").collect()
        if ";step=partitioning;lease=" in (r["userMetadata"] or "")
    ]
    assert len(marks) == 1, marks
    expected = snapshot(world.spark, world.src())
    assert_same_rows(expected, table_rows(world.spark, ".".join(mart)), BUSINESS, label="mart")


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_a_keyed_load_reads_across_an_upstream_repartition(world: World, load_type: str) -> None:
    """docs/load-types.md step 8: the rewritten rows are unchanged rows. The next load
    applies the one real change and writes no other row."""

    cur, _mart, table = _chain(world)
    copy = (world.target_db, "copy")
    business = enforce([("id", "integer"), ("region", "string"), ("v", "string")])
    load_between(world, load_type, cur, copy, feed_id="K", enforce_schema=business)
    before = {r["id"]: r for r in table_rows(world.spark, ".".join(copy))}
    world.sql(f"UPDATE {world.src()} SET v = 'x2' WHERE id = 1")
    load_between(
        world,
        "INCREMENTAL_CDC",
        (world.source_db, "src"),
        cur,
        feed_id="A",
        run_id="qa-run-2",
        partition_columns=["region"],
    )
    assert detail(world.spark, table)["partitionColumns"] == ["region"]
    load_between(
        world, load_type, cur, copy, feed_id="K", run_id="qa-run-2", enforce_schema=business
    )
    after = table_rows(world.spark, ".".join(copy))
    current = [r for r in after if r.get("__x_is_current", True)]
    assert_same_rows(snapshot(world.spark, world.src()), current, BUSINESS, label=load_type)
    assert len(after) == (4 if load_type == "SCD_TYPE_2" else 3)
    assert {r["id"]: r for r in after if r["id"] != 1} == {k: before[k] for k in (2, 3)}


def test_a_full_load_upstream_that_repartitions_stops_the_append_load(world: World) -> None:
    """docs/load-types.md step 8: a FULL_LOAD writes new rows and partitioning in one
    commit, so the rows cannot be told apart and nothing is appended."""

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    raw, cur, mart = (world.source_db, "src"), (world.target_db, "cur"), (world.target_db, "mart")
    load_between(world, "FULL_LOAD", raw, cur, feed_id="A")
    table = ".".join(cur)
    world.sql(f"ALTER TABLE {table} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    _append(world, cur, mart, "qa-run-1")
    before = table_rows(world.spark, ".".join(mart))
    # Any commit before the overwrite, as the lease makes one in a real run.
    world.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('qa.note' = 'before the overwrite')")
    world.insert(SCHEMA, [(3, "c", "z")])
    load_between(
        world, "FULL_LOAD", raw, cur, feed_id="A", run_id="qa-2", partition_columns=["region"]
    )
    with pytest.raises(DataFlowError) as caught:
        _append(world, cur, mart, "qa-run-2")
    assert caught.value.code == "HF-LOAD-012"
    assert table_rows(world.spark, ".".join(mart)) == before


@pytest.mark.parametrize("new_column", [False, True])
@pytest.mark.parametrize("position", ["first", "last", "only"])
def test_a_repartition_is_noticed_anywhere_in_the_range(
    world: World, position: str, new_column: bool
) -> None:
    """A source overwritten by hand with another partitioning, at any place of the range and
    together with a new column too, must not have its rows appended again."""

    world.create_source("id INT, region STRING", [(1, "a"), (2, "b")])
    assert world.load("APPEND_LOAD", run_id="qa-run-1").success
    before = table_rows(world.spark, world.tgt())
    if position == "last":
        world.sql(f"INSERT INTO {world.src()} VALUES (3, 'c')")
    frame = world.spark.table(world.src())
    if new_column:
        frame = frame.selectExpr("*", "1 AS extra")
    (
        frame.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("region")
        .saveAsTable(world.src())
    )
    if position == "first":
        world.sql(f"INSERT INTO {world.src()} (id, region) VALUES (3, 'c')")
    with pytest.raises(DataFlowError) as caught:
        world.load("APPEND_LOAD", run_id="qa-run-2")
    assert caught.value.code == "HF-LOAD-012"
    assert table_rows(world.spark, world.tgt()) == before


def test_an_overwrite_with_the_same_partitioning_is_still_appended(world: World) -> None:
    """docs/load-types.md "APPEND_LOAD": the rows of an overwrite are appended again."""

    world.create_source("id INT, region STRING", [(1, "a")], partitioned_by=["region"])
    assert world.load("APPEND_LOAD", run_id="qa-run-1").success
    world.sql(f"INSERT OVERWRITE {world.src()} VALUES (2, 'b'), (1, 'a')")
    assert world.load("APPEND_LOAD", run_id="qa-run-2").records_inserted == 2
