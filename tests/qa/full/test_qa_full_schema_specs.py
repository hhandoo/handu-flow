"""FULL_LOAD source schema changes and feed_specs: enforce_schema, partition_columns,
optimize_command (WHERE + ZORDER BY) and the RESERVED_COLUMN precondition."""

from __future__ import annotations

import re
from decimal import Decimal

import pytest
from hf_qa_full_helpers import (  # noqa: F401 - hf_qa_full_fast_listing is an autouse fixture
    FULL,
    added_partition_values,
    business_schema,
    commit_operation,
    data_change_versions,
    delta_log,
    fingerprint,
    hf_qa_full_fast_listing,
    history,
    partition_columns,
    schema_of,
    staging_tables,
    table_exists,
)
from hf_qa_helpers import World, assert_same_rows, latest_version, snapshot, table_rows

from handuflow import HanduflowError
from handuflow.data_flow_manager.dataclass.enforce_schema import EnforceSchema
from handuflow.data_flow_manager.dataclass.optimize_command import OptimizeCommand
from handuflow.data_flow_manager.dataclass.schema_field import SchemaField

SCHEMA = "id INT, name STRING, amount INT"
ROWS = [(1, "a", 10), (2, "b", 20), (3, None, None)]


def _assert_copy(world: World, version: int, label: str) -> None:
    spark = world.spark
    source_schema = schema_of(spark, world.src(), version)
    assert business_schema(schema_of(spark, world.tgt())) == source_schema, label
    assert_same_rows(
        snapshot(spark, world.src(), version),
        table_rows(spark, world.tgt()),
        [c for c, _ in source_schema],
        label=label,
    )


def _overwrite_source(world: World, schema: str, rows: list[tuple]) -> None:
    frame = world.spark.createDataFrame(rows, schema)
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        world.src()
    )


def test_source_schema_changes_reach_the_target(world: World) -> None:
    """docs/load-types.md "Schema changes in the source": "FULL_LOAD: the target takes the
    new schema." and "Loading the target from staging / FULL_LOAD": "Added source columns
    appear, dropped ones disappear and type changes apply." Three reloads in a row: columns
    added with ALTER TABLE (older rows hold NULL), a column dropped (the source rewritten
    without it), and types changed (INT -> BIGINT, INT -> STRING)."""
    spark = world.spark
    world.create_source(SCHEMA, ROWS)
    world.load(FULL)

    world.sql(f"ALTER TABLE {world.src()} ADD COLUMNS (score DOUBLE, tag STRING)")
    world.insert(
        "id INT, name STRING, amount INT, score DOUBLE, tag STRING", [(4, "d", 40, 1.5, "t")]
    )
    added = world.load(FULL)
    assert added.load_mode == "RELOAD"
    _assert_copy(world, latest_version(spark, world.src()), "added columns")
    assert business_schema(schema_of(spark, world.tgt()))[-2:] == [
        ("score", "double"),
        ("tag", "string"),
    ]
    old = [r for r in table_rows(spark, world.tgt()) if r["id"] in (1, 2, 3)]
    assert {(r["score"], r["tag"]) for r in old} == {(None, None)}

    _overwrite_source(world, "id INT, name STRING", [(1, "a"), (5, "e")])
    world.load(FULL)
    _assert_copy(world, latest_version(spark, world.src()), "removed columns")
    assert {"amount", "score", "tag"}.isdisjoint(spark.table(world.tgt()).columns)

    _overwrite_source(
        world, "id BIGINT, name STRING, amount STRING", [(10**12, "big", "ten"), (2, "b", None)]
    )
    world.load(FULL)
    _assert_copy(world, latest_version(spark, world.src()), "type change")
    assert business_schema(schema_of(spark, world.tgt())) == [
        ("id", "bigint"),
        ("name", "string"),
        ("amount", "string"),
    ]


ENFORCED = EnforceSchema(
    type="struct",
    fields=[
        SchemaField(name="id", type="long", nullable=False),
        SchemaField(name="amount", type="decimal(18,2)"),
        SchemaField(name="name", type="string"),
    ],
)


def test_enforce_schema_selects_and_casts_the_rows(world: World) -> None:
    """docs/load-types.md "Schema changes in the source": "feed_specs.enforce_schema, when
    set, selects and casts the change set to its fields before staging. It works the same
    way for every load type." The target holds exactly the schema's fields, in its order and
    types; values are the source values cast (oracle: Python Decimal); a column added to
    the source later is not selected."""
    spark = world.spark
    schema = "id INT, amount STRING, name STRING, extra STRING"
    world.create_source(
        schema, [(1, "1.50", "a", "x"), (2, "20.00", "b", "y"), (3, None, "c", "z")]
    )
    v1 = latest_version(spark, world.src())
    world.load(FULL, enforce_schema=ENFORCED)

    def expected(version: int) -> list[dict]:
        return [
            {
                "id": r["id"],
                "amount": None
                if r["amount"] is None
                else Decimal(r["amount"]).quantize(Decimal("0.01")),
                "name": r["name"],
            }
            for r in snapshot(spark, world.src(), version)
        ]

    assert business_schema(schema_of(spark, world.tgt())) == [
        ("id", "bigint"),
        ("amount", "decimal(18,2)"),
        ("name", "string"),
    ]
    assert_same_rows(expected(v1), table_rows(spark, world.tgt()), ["id", "amount", "name"])

    world.sql(f"ALTER TABLE {world.src()} ADD COLUMNS (later STRING)")
    world.insert(schema + ", later STRING", [(4, "4.25", "d", "w", "L")])
    v2 = latest_version(spark, world.src())
    world.load(FULL, enforce_schema=ENFORCED)
    assert [c for c, _ in business_schema(schema_of(spark, world.tgt()))] == [
        "id",
        "amount",
        "name",
    ]
    assert_same_rows(expected(v2), table_rows(spark, world.tgt()), ["id", "amount", "name"])


def test_enforce_schema_mismatch_fails_before_anything_is_written(world: World) -> None:
    """docs/ERROR_CODES.md HF-LOAD-005 ENFORCE_SCHEMA_MISMATCH "The source rows do not match
    feed_specs.enforce_schema"; docs/load-types.md "Staging is always complete before the
    target is touched". A field missing from the source fails the load; the existing target
    and the staging table are unchanged; with a matching schema the next run recovers."""
    spark = world.spark
    world.create_source(SCHEMA, ROWS)
    world.load(FULL)
    world.insert(SCHEMA, [(4, "d", 40)])
    target_before = fingerprint(spark, world.tgt())
    staging = f"{world.staging_db}.{staging_tables(spark, world.staging_db)[0]}"
    staging_before = fingerprint(spark, staging)
    bad = EnforceSchema(
        type="struct",
        fields=[SchemaField(name="id", type="long"), SchemaField(name="missing", type="string")],
    )

    with pytest.raises(HanduflowError) as raised:
        world.load(FULL, enforce_schema=bad)

    assert raised.value.code == "HF-LOAD-005"
    assert fingerprint(spark, world.tgt()) == target_before
    assert fingerprint(spark, staging) == staging_before
    result = world.load(FULL)
    assert result.load_mode == "RELOAD"
    _assert_copy(world, latest_version(spark, world.src()), "recovered after mismatch")


def test_partition_columns_are_applied_and_changed_with_the_data_commit(world: World) -> None:
    """docs/CONFIGURATION.md feed_specs.partition_columns: "the target is partitioned by
    these columns"; docs/load-types.md step 8 "Apply partition_columns" and step 4 "L == V
    ... Nothing is written". The target is partitioned as configured; a new partitioning
    takes effect with the next changed source (one data commit, files written with the new
    partition values); removing partition_columns unpartitions the target; an unchanged
    source with a different partition_columns writes nothing."""
    spark = world.spark
    schema = "id INT, p STRING, q STRING, v INT"
    world.create_source(schema, [(1, "a", "x", 1), (2, "b", "y", 2), (3, "a", "y", 3)])
    world.load(FULL, partition_columns=["p"])
    assert partition_columns(spark, world.tgt()) == ["p"]
    _assert_copy(world, latest_version(spark, world.src()), "partitioned by p")

    unchanged_before = fingerprint(spark, world.tgt())
    same_source = world.load(FULL, partition_columns=["q"])
    assert same_source.load_mode == "UNCHANGED"
    assert fingerprint(spark, world.tgt()) == unchanged_before

    world.insert(schema, [(4, "b", "x", 4)])
    before = max(delta_log(spark, world.tgt()))
    world.load(FULL, partition_columns=["q"])
    commits = delta_log(spark, world.tgt())
    new_data = [v for v in data_change_versions(commits) if v > before]
    assert len(new_data) == 1
    assert partition_columns(spark, world.tgt()) == ["q"]
    assert {tuple(sorted(pv)) for pv in added_partition_values(commits[new_data[0]])} == {("q",)}
    _assert_copy(world, latest_version(spark, world.src()), "partitioned by q")

    world.insert(schema, [(5, "c", "z", 5)])
    world.load(FULL, partition_columns=[])
    assert partition_columns(spark, world.tgt()) == []
    _assert_copy(world, latest_version(spark, world.src()), "unpartitioned")


def test_optimize_command_runs_where_and_zorder_after_the_load(world: World) -> None:
    """docs/CONFIGURATION.md optimize_command: "enabled (bool), where (map of column ->
    value), zorder_by (list). Runs OPTIMIZE after the load."; docs/load-types.md step 8 and
    "target_version: The target's Delta version after the load and its maintenance". The
    OPTIMIZE commit follows the data commit (which, for this initial load, also carries the
    properties: "Table properties", QA defect C38), has the WHERE predicate and the ZORDER
    BY columns, rewrites only the p = 'a' partition, changes no data; the target still
    equals the snapshot."""
    spark = world.spark
    schema = "id INT, p STRING, v INT"
    world.create_source(schema, [(i, "a" if i % 2 else "b", 100 - i) for i in range(1, 21)])
    world.insert(schema, [(i, "a" if i % 2 else "b", i) for i in range(21, 41)])
    optimize = OptimizeCommand(enabled=True, where=[{"p": "a"}], zorder_by=["v"])

    result = world.load(FULL, partition_columns=["p"], optimize_command=optimize)

    _assert_copy(world, latest_version(spark, world.src()), "after optimize")
    operations = history(spark, world.tgt())
    names = [op for _, op, _ in operations]
    optimize_at = names.index("OPTIMIZE")
    assert optimize_at == 1, names
    assert names[0] in ("CREATE TABLE AS SELECT", "CREATE OR REPLACE TABLE AS SELECT"), names
    assert "SET TBLPROPERTIES" not in names, names
    parameters = operations[optimize_at][2]
    assert parameters["zOrderBy"] == '["v"]'
    assert re.search(r"\bp\b\s*=\s*'?a'?", parameters["predicate"]), parameters
    commits = delta_log(spark, world.tgt())
    optimize_version = operations[optimize_at][0]
    assert optimize_version not in data_change_versions(commits)
    assert {pv.get("p") for pv in added_partition_values(commits[optimize_version])} == {"a"}
    assert result.target_version == latest_version(spark, world.tgt())


@pytest.mark.parametrize("reserved", ["__x_custom", "__X_Mixed", "_change_type", "_commit_version"])
def test_reserved_source_column_is_refused_before_anything_is_written(
    world: World, reserved: str
) -> None:
    """docs/load-types.md "Preconditions": "No source column starts with __x_ or is named
    _change_type, _commit_version or _commit_timestamp | all | load | RESERVED_COLUMN" and
    step 3 "Any failure stops the load before anything is written." (HF-LOAD-015). Neither
    the target nor a staging table is created."""
    spark = world.spark
    world.create_source(f"id INT, `{reserved}` STRING", [(1, "x")], change_feed=False)

    with pytest.raises(HanduflowError) as raised:
        world.load(FULL)

    assert raised.value.code == "HF-LOAD-015"
    assert not table_exists(spark, world.tgt())
    assert staging_tables(spark, world.staging_db) == []
