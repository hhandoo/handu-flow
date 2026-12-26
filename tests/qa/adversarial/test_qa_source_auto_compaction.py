"""Auto-compaction of the source between and inside the ranges, with altered values."""

from __future__ import annotations

from collections import Counter

import pytest
from hf_qa_helpers import World, latest_version
from hf_qa_tracker_helpers import (
    FD,
    FE,
    FF,
    PLAIN,
    SCHEMA,
    TWICE,
    VALID,
    Tracker,
    feed_alters_something,
    goose_bay,  # noqa: F401 - autouse fixture
    history,
    merge,
    row,
    set_property,
    text,
)

from handuflow.platform.exceptions import HanduflowError

AUTO = "delta.autoOptimize.autoCompact"


@pytest.fixture(autouse=True)
def compact_two_files(set_conf) -> None:
    set_conf("spark.databricks.delta.autoCompact.minNumFiles", "2")


def compactions(world: World, after: int) -> list[int]:
    return [
        r["version"]
        for r in history(world)
        if r["operation"] == "OPTIMIZE"
        and r["version"] > after
        and str((r["operationParameters"] or {}).get("auto")).lower() == "true"
    ]


@pytest.mark.parametrize(
    ("load_type", "vectors"),
    [
        ("APPEND_LOAD", False),
        ("APPEND_LOAD", True),
        ("INCREMENTAL_CDC", False),
        ("SCD_TYPE_2", True),
    ],
)
def test_auto_compaction_between_and_inside_ranges(
    world: World, load_type: str, vectors: bool
) -> None:
    """ids are unique, so no row is ambiguous: every load must succeed and be exact."""

    world.create_source(SCHEMA)
    set_property(world, "delta.enableDeletionVectors", str(vectors).lower())
    src = world.src()
    run = Tracker(world, load_type)
    run.commit(f"INSERT INTO {src} VALUES {row(1, FF)}, {row(2, VALID)}, {row(3)}, {row(4, FD)}")
    run.commit(f"INSERT INTO {src} VALUES {row(5, FE, '1582-10-05')}, {row(6, micros=TWICE)}")
    run.load()

    # The range starts with an insert whose compaction rewrites files from before L too.
    set_property(world, AUTO, "true")
    start = latest_version(world.spark, src)
    run.commit(
        f"INSERT INTO {src} VALUES {row(10, FE)}, {row(11, VALID)}, {row(12, day='1582-10-14')}, "
        f"{row(13, micros=TWICE)}",
        "id BETWEEN 10 AND 13",
    )
    run.commit(merge(world, row(1, FE), row(14, FF), row(15, VALID)), "id IN (14, 15)")
    run.commit(f"DELETE FROM {src} WHERE id = 4")
    run.commit(f"INSERT INTO {src} VALUES {row(16, 'C3')}, {row(17)}", "id IN (16, 17)")
    run.commit(f"UPDATE {src} SET d = DATE'1582-10-09' WHERE id = 5")
    assert compactions(world, start), "no auto-compaction inside the range"
    feed_alters_something(world, start + 1)
    run.load()

    # Compaction as the last commit of the source: V is an OPTIMIZE.
    at_l = latest_version(world.spark, src)
    for id_ in (20, 21, 22):
        run.commit(
            f"INSERT INTO {src} VALUES {row(id_, FF)}, {row(id_ + 10)}",
            f"id IN ({id_}, {id_ + 10})",
        )
    assert compactions(world, at_l), "no auto-compaction after the second load"
    run.load()
    world.sql(f"OPTIMIZE {src} ZORDER BY (id)")
    run.load()


def test_append_without_a_unique_column_is_exact_or_refused(world: World) -> None:
    """Rows that look alike, compacted after nearly every commit. What each statement inserts
    is known from the statement itself."""

    import random

    seeded = random.Random(20261225)
    src, tgt, spark = world.src(), world.tgt(), world.spark
    world.create_source("k INT, name STRING")
    set_property(world, "delta.enableDeletionVectors", "false")
    set_property(world, AUTO, "true")
    values = [FF, FE, VALID, PLAIN]

    def rows(table: str) -> Counter:
        return Counter(
            tuple(r)
            for r in spark.table(table).selectExpr("k", "hex(CAST(name AS BINARY))").collect()
        )

    def pair() -> tuple[int, str]:
        return seeded.randint(1, 2), seeded.choice(values)

    def insert(count: int) -> list[tuple[int, str]]:
        new = [pair() for _ in range(count)]
        world.sql(f"INSERT INTO {src} VALUES " + ", ".join(f"({k}, {text(v)})" for k, v in new))
        return new

    insert(4)
    loaded = 0
    expected: Counter | None = None
    for index in range(6):
        inserted: list[tuple[int, str]] = []
        if expected is None:
            assert world.load("APPEND_LOAD", run_id=f"first-{index}").success
            expected = rows(src)
            assert rows(tgt) == expected
        inserted += insert(seeded.randint(1, 3))
        if index % 2:
            (k, v), (new_k, new_v) = pair(), pair()
            matched = spark.table(src).where(f"k = {k}").count()
            world.sql(
                f"MERGE INTO {src} t USING (SELECT {k} AS k, 0 AS new_k, {text(v)} AS name "
                f"UNION ALL SELECT 99, {new_k}, {text(new_v)}) s ON t.k = s.k "
                "WHEN MATCHED THEN UPDATE SET name = s.name "
                "WHEN NOT MATCHED THEN INSERT (k, name) VALUES (s.new_k, s.name)"
            )
            inserted.append((new_k, new_v))
            if not matched:
                inserted.append((0, v))
        before = (latest_version(spark, tgt), rows(tgt))
        try:
            assert world.load("APPEND_LOAD", run_id=f"run-{index}").success
        except HanduflowError as error:
            assert error.code == "HF-LOAD-012", str(error)
            assert (latest_version(spark, tgt), rows(tgt)) == before
            world.sql(f"DROP TABLE {tgt}")
            expected = None
            continue
        loaded += 1
        expected.update(inserted)
        assert rows(tgt) == expected, f"round {index}"
    assert compactions(world, 0) and loaded
