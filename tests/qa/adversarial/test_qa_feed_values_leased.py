"""Append matching of altered values with the target lease on (Orchestrator.run)."""

from __future__ import annotations

import re
from collections import Counter
from pathlib import Path

import pytest
from hf_qa_helpers import Project, World, feed_yaml, latest_version, table_property
from hf_qa_tracker_helpers import (
    FD,
    FE,
    FF,
    SCHEMA,
    SHOWN,
    TWICE,
    VALID,
    goose_bay,  # noqa: F401 - autouse fixture
    merge,
    row,
    set_property,
    text,
)
from pyspark.sql import DataFrame

from handuflow.platform.exceptions import HanduflowError

LEASE = "handuflow:lease:"


def business(frame: DataFrame) -> Counter:
    return Counter(tuple(r) for r in frame.selectExpr(*SHOWN).collect())


def at(world: World, table: str, version: int, where: str = "true") -> Counter:
    return business(
        world.spark.read.format("delta").option("versionAsOf", version).table(table).where(where)
    )


def codes(error: BaseException | None) -> set[str]:
    found: set[str] = set()
    while error is not None:
        found |= set(re.findall(r"HF-LOAD-\d{3}", f"{getattr(error, 'code', '')} {error}"))
        error = error.__cause__
    return found


def leased(world: World, table: str) -> bool:
    rows = world.spark.sql(f"DESCRIBE HISTORY {table}").select("userMetadata").collect()
    return any((r["userMetadata"] or "").startswith(LEASE) for r in rows)


def test_leased_append_of_altered_inserts(world: World, tmp_path: Path) -> None:
    """Unique ids: the leased append must be exact, row for row, over two ranges."""

    src, tgt = world.src(), world.tgt()
    world.create_source(SCHEMA)
    set_property(world, "delta.enableDeletionVectors", "false")
    world.sql(f"INSERT INTO {src} VALUES {row(1, FF)}, {row(2, VALID)}, {row(3)}")
    project = Project(tmp_path / "project", world.staging_db)
    project.add_feed(
        "feed.yml",
        feed_yaml("feed", "APPEND_LOAD", (world.source_db, "src"), (world.target_db, "tgt")),
    )
    result = project.run(world.spark)
    assert result.success, result
    expected = at(world, src, latest_version(world.spark, src))
    assert business(world.spark.table(tgt)) == expected
    for base in (10, 20):
        world.sql(
            f"INSERT INTO {src} VALUES {row(base, FE)}, {row(base + 1, VALID, '1582-10-05')}, "
            f"{row(base + 2, micros=TWICE)}"
        )
        expected += at(
            world, src, latest_version(world.spark, src), f"id BETWEEN {base} AND {base + 2}"
        )
        world.sql(merge(world, row(1, FD, n=base), row(base + 3, FF), row(base + 4, VALID)))
        expected += at(
            world, src, latest_version(world.spark, src), f"id IN ({base + 3}, {base + 4})"
        )
        result = project.run(world.spark)
        assert result.success, result
        assert business(world.spark.table(tgt)) == expected
    result = project.run(world.spark)  # nothing new
    assert result.success, result
    assert business(world.spark.table(tgt)) == expected
    assert leased(world, tgt), "the run took no lease"


def test_leased_append_refuses_what_it_cannot_tell_apart(world: World, tmp_path: Path) -> None:
    """One commit updates a row to X'FE' and inserts X'FF', all else equal: HF-LOAD-012, no
    row written and no progress recorded; the lease is released, so the recovery runs."""

    src, tgt, spark = world.src(), world.tgt(), world.spark
    world.create_source("id INT, name STRING")
    set_property(world, "delta.enableDeletionVectors", "false")
    world.sql(f"INSERT INTO {src} VALUES (1, 'a')")
    project = Project(tmp_path / "project", world.staging_db)
    project.add_feed(
        "feed.yml",
        feed_yaml("feed", "APPEND_LOAD", (world.source_db, "src"), (world.target_db, "tgt")),
    )
    assert project.run(spark).success
    recorded = table_property(spark, tgt, "handuflow.sourceVersion")
    world.sql(
        f"MERGE INTO {src} t USING (SELECT 1 AS k, {text(FE)} AS name UNION ALL "
        f"SELECT 2, {text(FF)}) s ON t.id = s.k WHEN MATCHED THEN UPDATE SET name = s.name "
        "WHEN NOT MATCHED THEN INSERT (id, name) VALUES (1, s.name)"
    )

    def names() -> list[str]:
        return sorted(r[0] for r in spark.table(tgt).selectExpr("hex(name)").collect())

    with pytest.raises(HanduflowError) as caught:
        project.run(spark)
    assert "HF-LOAD-012" in codes(caught.value), caught.value
    assert names() == ["61"]
    assert table_property(spark, tgt, "handuflow.sourceVersion") == recorded
    world.sql(
        f"ALTER TABLE {tgt} SET TBLPROPERTIES ('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
    )
    assert project.run(spark).success
    assert names() == ["61", FE, FF]


def test_append_behind_a_leased_merge_target(world: World, tmp_path: Path) -> None:
    """raw -(INCREMENTAL_CDC)-> mid -(APPEND_LOAD)-> tgt in one leased run. Lease and progress
    commits of mid lie inside the append's range; its MERGE updates and inserts altered rows
    in one commit. Only keys new in mid are appended, with mid's exact values."""

    src, mid, tgt, spark = world.src(), world.tgt("mid"), world.tgt(), world.spark
    world.create_source(SCHEMA)
    world.sql(f"INSERT INTO {src} VALUES {row(1, FF)}, {row(2, VALID)}, {row(3)}")
    schema = {
        "type": "struct",
        "fields": [
            {"name": name, "type": kind, "nullable": True, "metadata": {}}
            for name, kind in [
                ("id", "integer"),
                ("name", "string"),
                ("d", "date"),
                ("ts", "timestamp"),
                ("n", "integer"),
            ]
        ],
    }
    project = Project(tmp_path / "project", world.staging_db)
    project.add_feed(
        "a.yml",
        feed_yaml("A", "INCREMENTAL_CDC", (world.source_db, "src"), (world.target_db, "mid")),
    )
    assert project.run(spark).success
    world.sql(f"ALTER TABLE {mid} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    project.add_feed(
        "b.yml",
        feed_yaml(
            "B",
            "APPEND_LOAD",
            (world.target_db, "mid"),
            (world.target_db, "tgt"),
            depends_on=["A"],
            enforce_schema=schema,
        ),
    )
    assert project.run(spark).success
    expected = at(world, src, latest_version(spark, src))
    assert business(spark.table(tgt)) == expected
    for base in (10, 20):
        world.sql(
            merge(world, row(1, FD, n=base), row(base, FE), row(base + 1, VALID, "1582-10-05"))
        )
        world.sql(f"INSERT INTO {src} VALUES {row(base + 2, micros=TWICE)}")
        version = latest_version(spark, src)
        assert project.run(spark).success
        assert business(spark.table(mid)) == at(world, src, version)
        expected += at(world, src, version, f"id BETWEEN {base} AND {base + 2}")
        assert business(spark.table(tgt)) == expected
    assert leased(world, mid) and leased(world, tgt)
