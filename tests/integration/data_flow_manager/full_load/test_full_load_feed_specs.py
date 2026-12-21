"""Stage 7: feed_specs settings that the full load must honour.

Each setting is valid configuration (validation accepts it), so loading a feed
that sets it should have the documented effect on the target.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_full_load_helpers import (
    CustomSelection,
    EnforceSchema,
    OptimizeCommand,
    Rig,
    SchemaField,
)

ROWS = [(1, "ann", "eu"), (2, "bob", "us"), (3, "cy", "eu")]
SCHEMA = "id INT, name STRING, region STRING"


def test_partition_columns_partition_the_target(rig: Rig) -> None:
    """
    feed_specs.partition_columns: the target is partitioned by those columns.
    """
    rig.write_source(ROWS, SCHEMA)

    rig.load(rig.manifest(partition_columns=["region"]))

    detail = rig.spark.sql(f"DESCRIBE DETAIL {rig.target}").first()
    assert list(detail["partitionColumns"]) == ["region"]


def test_optimize_command_compacts_the_target(rig: Rig) -> None:
    """
    feed_specs.optimize_command.enabled: the target is OPTIMIZEd after the load.
    """
    rig.write_source(ROWS * 3, SCHEMA, files=6)

    rig.load(rig.manifest(optimize_command=OptimizeCommand(enabled=True, zorder_by=["id"])))

    assert "OPTIMIZE" in rig.history(rig.target)


def test_vacuum_hours_vacuum_the_target(rig: Rig) -> None:
    """
    feed_meta.vacuum_hours: the target is vacuumed with that retention after a load.
    """
    rig.spark.conf.set("spark.databricks.delta.vacuum.logging.enabled", "true")
    try:
        rig.write_source(ROWS, SCHEMA)

        rig.load()

        assert any(op.startswith("VACUUM") for op in rig.history(rig.target))
    finally:
        rig.spark.conf.unset("spark.databricks.delta.vacuum.logging.enabled")


def test_custom_selection_sql_decides_what_is_loaded(rig: Rig, tmp_path: Path) -> None:
    """
    feed_specs.custom_selection: when enabled, the rows loaded are the result of
    the SQL file, not the whole source table.
    """
    rig.write_source(ROWS, SCHEMA)
    sql_file = tmp_path / "eu_only.sql"
    sql_file.write_text(f"SELECT id, name FROM {rig.source} WHERE region = 'eu'", "utf-8")

    rig.load(rig.manifest(custom_selection=CustomSelection(enabled=True, sql_file=str(sql_file))))

    assert rig.columns(rig.target)[:2] == ["id", "name"]
    assert "region" not in rig.columns(rig.target)
    assert rig.rows(rig.target, "id", "name") == [(1, "ann"), (3, "cy")]


@pytest.mark.parametrize("custom_selection_enabled", [False, True])
def test_a_matching_enforce_schema_loads(
    rig: Rig,
    tmp_path: Path,
    custom_selection_enabled: bool,
) -> None:
    """
    An enforce_schema that exactly matches the source must not break the load,
    with or without custom selection.
    """
    rig.write_source(ROWS, SCHEMA)
    sql_file = tmp_path / "all.sql"
    sql_file.write_text(f"SELECT * FROM {rig.source}", "utf-8")
    schema = EnforceSchema(
        type="struct",
        fields=[
            SchemaField("id", "integer"),
            SchemaField("name", "string"),
            SchemaField("region", "string"),
        ],
    )

    rig.load(
        rig.manifest(
            enforce_schema=schema,
            custom_selection=CustomSelection(
                enabled=custom_selection_enabled, sql_file=str(sql_file)
            ),
        )
    )

    assert rig.rows(rig.target, "id", "name", "region") == sorted(ROWS)
