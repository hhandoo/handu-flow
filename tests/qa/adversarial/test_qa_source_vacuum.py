"""Source files removed by a real VACUUM (0 hours) that the range does, or does not, need."""

from __future__ import annotations

import pytest
from hf_qa_helpers import World, latest_version
from hf_qa_tracker_helpers import (
    ALL,
    FD,
    FE,
    FF,
    SCHEMA,
    TWICE,
    VALID,
    Tracker,
    feed_alters_something,
    goose_bay,  # noqa: F401 - autouse fixture
    merge,
    row,
    set_property,
)


@pytest.fixture(autouse=True)
def real_vacuum(set_conf) -> None:
    set_conf("spark.databricks.delta.retentionDurationCheck.enabled", "false")


def files_on_disk(world: World) -> set[str]:
    from pathlib import Path

    location = world.spark.sql(f"DESCRIBE DETAIL {world.src()}").first()["location"]
    root = Path(location.removeprefix("file://").removeprefix("file:"))
    return {str(p) for p in root.rglob("*.parquet") if "_delta_log" not in str(p)}


def vacuum(world: World) -> int:
    """VACUUM everything no current version needs; how many files that removed."""

    before = files_on_disk(world)
    world.sql(f"VACUUM {world.src()} RETAIN 0 HOURS")
    return len(before - files_on_disk(world))


@pytest.mark.parametrize("load_type", ALL)
def test_vacuum_of_files_the_range_does_not_need(world: World, load_type: str) -> None:
    """Files replaced before L are removed before the range and again inside it. Every
    file of the range still exists, so each load must succeed and be exact."""

    world.create_source(SCHEMA)
    set_property(world, "delta.enableDeletionVectors", "false")
    src = world.src()
    run = Tracker(world, load_type)
    run.commit(f"INSERT INTO {src} VALUES {row(1, FF)}, {row(2, VALID)}, {row(3)}")
    run.commit(f"INSERT INTO {src} VALUES {row(4, FE, '1582-10-05')}, {row(5, micros=TWICE)}")
    run.commit(f"UPDATE {src} SET n = 1 WHERE id = 3")
    world.sql(f"OPTIMIZE {src}")
    run.load()
    assert vacuum(world) > 0  # before the range; its own commits start the range

    start = latest_version(world.spark, src)
    run.commit(
        f"INSERT INTO {src} VALUES {row(10, FE)}, {row(11, VALID)}, {row(12, micros=TWICE)}",
        "id BETWEEN 10 AND 12",
    )
    run.commit(f"INSERT INTO {src} VALUES {row(13, day='1582-10-06')}, {row(14)}", "id IN (13, 14)")
    vacuum(world)  # inside the range, nothing of it replaced yet
    run.commit(merge(world, row(1, FD), row(15, FF), row(16, VALID)), "id IN (15, 16)")
    run.commit(f"DELETE FROM {src} WHERE id = 2")
    feed_alters_something(world, start + 1)
    run.load()
    vacuum(world)
    run.load()  # nothing but a VACUUM: no change


@pytest.mark.parametrize("load_type", ALL)
def test_vacuum_of_change_data_inside_the_range(world: World, load_type: str) -> None:
    """The range's MERGE wrote change data files and replaced a data file; both are gone."""

    world.create_source(SCHEMA)
    set_property(world, "delta.enableDeletionVectors", "false")
    src = world.src()
    run = Tracker(world, load_type)
    run.commit(f"INSERT INTO {src} VALUES {row(1, FF)}, {row(2, VALID)}, {row(3)}")
    run.load()
    run.commit(merge(world, row(1, FE), row(10, FF)), "id = 10")
    assert vacuum(world) > 0
    run.commit(f"INSERT INTO {src} VALUES {row(11, FE)}", "id = 11")
    assert run.load({"HF-LOAD-012"}) == "HF-LOAD-012"
    # The snapshot at L is gone as well: refused again, and nothing is written.
    run.ask_for_comparison()
    assert run.load({"HF-LOAD-012"}) == "HF-LOAD-012"


@pytest.mark.parametrize("skip_missing", [False, True])
@pytest.mark.parametrize("load_type", ALL)
def test_vacuum_of_the_inserted_files_then_the_documented_recovery(
    world: World, set_conf, load_type: str, skip_missing: bool
) -> None:
    """Partition n=1 is loaded at L and never touched again; the inserts go to n=2, are
    compacted and vacuumed. The feed is gone (HF-LOAD-012, also when Spark is told to skip
    missing files), the snapshots at L and V are not, so the recovery must be exact."""

    world.create_source(SCHEMA, partitioned_by=["n"])
    src = world.src()
    run = Tracker(world, load_type)
    run.commit(f"INSERT INTO {src} VALUES {row(1, FF, n=1)}, {row(2, VALID, n=1)}, {row(3, n=1)}")
    run.load()
    run.commit(
        f"INSERT INTO {src} VALUES {row(10, FE, n=2)}, {row(11, VALID, n=2)}", "id IN (10, 11)"
    )
    run.commit(
        f"INSERT INTO {src} VALUES {row(12, FF, '1582-10-07', n=2)}, {row(13, micros=TWICE, n=2)}",
        "id IN (12, 13)",
    )
    world.sql(f"OPTIMIZE {src} WHERE n = 2")
    assert vacuum(world) > 0
    if skip_missing:
        set_conf("spark.sql.files.ignoreMissingFiles", "true")
    assert run.load({"HF-LOAD-012"}) == "HF-LOAD-012"
    run.ask_for_comparison()
    run.load()
    run.commit(f"INSERT INTO {src} VALUES {row(14, FD, n=2)}", "id = 14")
    run.load()
