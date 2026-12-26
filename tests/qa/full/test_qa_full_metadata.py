"""FULL_LOAD metadata columns, row hash and table properties, and in which Delta commit the
properties are set. The row hash is recomputed with hashlib; commits are read from the
target's _delta_log JSON files."""

from __future__ import annotations

import datetime as dt

from hf_qa_full_helpers import (  # noqa: F401 - hf_qa_full_fast_listing is an autouse fixture
    FULL,
    HANDUFLOW_PROPERTIES,
    METADATA_COLUMNS,
    P_LOAD_TYPE,
    P_SOURCE_TABLE_ID,
    P_SOURCE_VERSION,
    commit_configuration,
    commit_operation,
    configuration_as_of,
    data_change_versions,
    delta_log,
    expected_row_hash,
    handuflow_properties,
    hf_qa_full_fast_listing,
    schema_of,
    table_id,
)
from hf_qa_helpers import World, assert_same_rows, latest_version, snapshot, table_rows

SCHEMA = "id INT, name STRING, code STRING"
COLUMNS = ["id", "name", "code"]
ROWS = [
    (1, "alpha", "x"),
    (2, None, "y"),
    (3, 'é "quoted" / \\ back', None),
    (4, "", "z"),
    (None, "no key", "k"),
    (6, "日本語", "ü"),
]


def test_metadata_columns_match_the_documented_meaning(world: World) -> None:
    """docs/load-types.md "Metadata columns": __x_run_id = "Run that loaded the row",
    __x_load_type = "Load type that loaded the row", __x_source_version = "Source commit
    version the row came from (V for snapshot rows)", __x_ingestion_date = "Time the row
    was staged" and "The load time is captured once per load, so every row a load writes
    has the same timestamp". __x_row_hash = "SHA-256 of the row's business columns ... in
    sorted column-name order, serialized with to_json" (recomputed with hashlib; to_json
    leaves out NULL fields)."""
    spark = world.spark
    world.create_source(SCHEMA, ROWS[:3])
    world.insert(SCHEMA, ROWS[3:])
    version = latest_version(spark, world.src())

    before = dt.datetime.now()
    result = world.load(FULL, run_id="qa-meta-run-42")
    after = dt.datetime.now()

    assert result.success is True
    target_schema = dict(schema_of(spark, world.tgt()))
    assert [c for c in spark.table(world.tgt()).columns if c.startswith("__x_")] == list(
        METADATA_COLUMNS
    )
    assert target_schema["__x_source_version"] == "bigint"
    assert target_schema["__x_ingestion_date"] == "timestamp"
    rows = table_rows(spark, world.tgt())
    assert_same_rows(snapshot(spark, world.src(), version), rows, COLUMNS)
    assert {r["__x_run_id"] for r in rows} == {"qa-meta-run-42"}
    assert {r["__x_load_type"] for r in rows} == {FULL}
    assert {r["__x_source_version"] for r in rows} == {version}
    stamps = {r["__x_ingestion_date"] for r in rows}
    assert len(stamps) == 1, stamps
    (stamp,) = stamps
    slack = dt.timedelta(seconds=1)
    assert before - slack <= stamp <= after + slack, (before, stamp, after)
    for row in rows:
        assert row["__x_row_hash"] == expected_row_hash(row, COLUMNS), row


def test_row_hash_ignores_column_order_and_added_null_columns(world: World) -> None:
    """docs/load-types.md "Metadata columns": "Reordering source columns never looks like a
    change." and "A newly added column that is null does not change existing hashes." The
    source is rewritten with its columns in another order, then gains a column that is NULL
    for the old rows; the old rows keep their hashes and the new row's hash covers the new
    column (recomputed independently)."""
    spark = world.spark
    world.create_source("id INT, name STRING", [(1, "a"), (2, "b"), (3, None)])
    world.load(FULL)
    first = {r["id"]: r["__x_row_hash"] for r in table_rows(spark, world.tgt())}
    assert first == {
        i: expected_row_hash({"id": i, "name": n}, ["id", "name"])
        for i, n in [(1, "a"), (2, "b"), (3, None)]
    }

    reordered = spark.createDataFrame([("a", 1), ("b", 2), (None, 3)], "name STRING, id INT")
    reordered.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        world.src()
    )
    assert [c for c, _ in schema_of(spark, world.src())] == ["name", "id"]
    reload = world.load(FULL)
    assert reload.load_mode == "RELOAD"
    assert {r["id"]: r["__x_row_hash"] for r in table_rows(spark, world.tgt())} == first

    world.sql(f"ALTER TABLE {world.src()} ADD COLUMNS (extra STRING)")
    world.insert("name STRING, id INT, extra STRING", [("d", 4, "new")])
    world.load(FULL)
    hashes = {r["id"]: r["__x_row_hash"] for r in table_rows(spark, world.tgt())}
    assert {k: hashes[k] for k in first} == first
    assert hashes[4] == expected_row_hash(
        {"id": 4, "name": "d", "extra": "new"}, ["id", "name", "extra"]
    )


def test_initial_load_sets_the_properties_in_the_data_commit(world: World) -> None:
    """Regression for QA defect C38 (fixed). docs/load-types.md "Reference / Table properties": "An initial load
    creates the target with these properties in the same commit as its data. Later loads
    set them in one ALTER TABLE commit right after the data commit." Oracle: the target's
    _delta_log JSON. The commit that adds the initial data must carry handuflow.loadType,
    handuflow.sourceVersion = V and handuflow.sourceTableId in its metaData configuration,
    and the initial load needs no separate SET TBLPROPERTIES commit."""
    spark = world.spark
    world.create_source(SCHEMA, ROWS)
    version = latest_version(spark, world.src())
    world.load(FULL)

    commits = delta_log(spark, world.tgt())
    data_commits = data_change_versions(commits)
    assert data_commits == [0]
    expected = {
        P_LOAD_TYPE: FULL,
        P_SOURCE_VERSION: str(version),
        P_SOURCE_TABLE_ID: table_id(spark, world.src()),
    }
    at_data_commit = {
        k: v for k, v in configuration_as_of(commits, data_commits[0]).items() if k in expected
    }
    assert at_data_commit == expected, (
        f"properties at the initial data commit v{data_commits[0]}: {at_data_commit}; "
        f"operations: {[(v, commit_operation(a)) for v, a in sorted(commits.items())]}"
    )
    assert "SET TBLPROPERTIES" not in [commit_operation(a) for a in commits.values()]


def test_later_load_sets_the_properties_in_one_alter_commit_after_the_data_commit(
    world: World,
) -> None:
    """docs/load-types.md "Reference / Table properties": "Later loads set them in one ALTER
    TABLE commit right after the data commit." Step 6: one data commit per load. Step 8:
    maintenance (VACUUM) follows; it changes no data. The ALTER commit sets all three
    properties with the new V and the new source table id."""
    spark = world.spark
    world.create_source(SCHEMA, ROWS)
    world.load(FULL)
    before = max(delta_log(spark, world.tgt()))
    world.insert(SCHEMA, [(7, "g", "h")])
    version = latest_version(spark, world.src())

    result = world.load(FULL)

    commits = delta_log(spark, world.tgt())
    new_versions = sorted(v for v in commits if v > before)
    data_commits = [v for v in data_change_versions(commits) if v > before]
    assert len(data_commits) == 1, data_commits
    data_version = data_commits[0]
    assert data_version == new_versions[0]
    alter_actions = commits[data_version + 1]
    assert commit_operation(alter_actions) == "SET TBLPROPERTIES"
    configuration = commit_configuration(alter_actions) or {}
    assert {k: configuration.get(k) for k in HANDUFLOW_PROPERTIES} == {
        P_LOAD_TYPE: FULL,
        P_SOURCE_VERSION: str(version),
        P_SOURCE_TABLE_ID: table_id(spark, world.src()),
    }
    later_operations = [commit_operation(commits[v]) for v in new_versions[2:]]
    assert all(op is not None and op.startswith("VACUUM") for op in later_operations), (
        later_operations
    )
    assert result.target_version == new_versions[-1] == latest_version(spark, world.tgt())
    assert handuflow_properties(spark, world.tgt())[P_SOURCE_VERSION] == str(version)
