"""Partitioning: create, change later, case mismatch (C41), and the effect of handu-flow's
own re-partitioning on a downstream APPEND_LOAD (C48).

Oracle: DESCRIBE DETAIL / DESCRIBE HISTORY, Delta table ids, source snapshots by time
travel, and the target's own change feed read directly.
"""

from __future__ import annotations

import pytest
from hf_qa_helpers import (
    World,
    assert_same_rows,
    check_scd2_invariants,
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

    QA-DEFECT C48 (also the downstream effect of C41). Observed on Delta 4.5: A's
    re-partitioning (CREATE OR REPLACE TABLE AS SELECT) is a partitioning change that
    Delta's change feed refuses to read across (DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_
    SCHEMA_CHANGE), so B fails with HF-LOAD-012 and can only recover by dropping its
    APPEND_LOAD target and re-loading from the current snapshot of cur.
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
