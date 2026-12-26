"""All four load types, end to end through the Orchestrator, on millions of rows.

The tests run in order and share one world: one change-feed source table and four
targets (FULL_LOAD, APPEND_LOAD, INCREMENTAL_CDC, SCD_TYPE_2 with a composite key).
Each test changes the source, runs the Orchestrator and checks every target against
an oracle rebuilt from the source's Delta history (see hf_scale_helpers). Each test
reports all problems of all four targets at once.

Run with HF_SCALE=1 (see conftest.py for the other settings).
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from hf_scale_helpers import FEEDS, KEY_SHIFT, ROWS, World, check_all, compare, generate
from pyspark.sql import SparkSession

N = ROWS
M = max(N // 10, 1)  # rows inserted per cycle
K = max(M // 2, 1)


def report(problems: list[str]) -> None:
    assert not problems, "\n".join(["", *problems])


@pytest.fixture(scope="module")
def world(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Iterator[World]:
    created = World.create(spark, tmp_path_factory.mktemp("scale_handuflow_dir"))
    yield created
    created.drop()


def test_01_initial_load(world: World) -> None:
    """Every target is created from an N-row snapshot."""
    problems: list[str] = []
    world.insert(generate(world.spark.range(0, N), "name_"))

    if world.run(problems):
        check_all(world, problems)
    report(problems)


def test_02_updates_deletes_inserts_and_null_flips(world: World) -> None:
    """Updates, deletes, inserts and null<->value changes in separate commits."""
    problems: list[str] = []
    world.sql("UPDATE {src} SET name = CONCAT(name, '_u1'), amount = amount + 1 WHERE id % 10 = 0")
    world.sql("DELETE FROM {src} WHERE id % 20 = 1")
    world.insert(generate(world.spark.range(N, N + M), "c2_"))
    world.sql(
        "UPDATE {src} SET note = CASE WHEN note IS NULL THEN 'filled' ELSE NULL END "
        "WHERE id % 13 = 0"
    )

    if world.run(problems):
        check_all(world, problems)
    report(problems)


def test_03_unchanged_source_writes_nothing(world: World) -> None:
    """A run with no source change leaves every target's data and Delta version as is."""
    problems: list[str] = []
    before = {feed: world.data_version(world.target(feed)) for feed in FEEDS}

    if world.run(problems):
        for feed, version in before.items():
            after = world.data_version(world.target(feed))
            if after != version:
                problems.append(f"{feed}: target moved from version {version} to {after}")
        check_all(world, problems)
    report(problems)


def test_04_mixed_commits_in_one_range(world: World) -> None:
    """
    One load range holding: a key updated twice, delete then re-insert of the same
    keys, rows inserted then deleted, key changes, and a MERGE that updates and
    inserts in one commit.
    """
    problems: list[str] = []
    spark = world.spark
    world.sql("UPDATE {src} SET name = CONCAT(name, '_a') WHERE id % 10 = 5")
    world.sql("UPDATE {src} SET name = CONCAT(name, '_b'), amount = amount * 2 WHERE id % 10 = 5")
    world.sql("DELETE FROM {src} WHERE id % 40 = 3 AND id < " + str(N))
    world.insert(generate(spark.range(0, N).where("id % 40 = 3"), "reborn_"))
    start = N + M
    world.insert(generate(spark.range(start, start + K), "c4_"))
    world.sql(f"DELETE FROM {{src}} WHERE id >= {start} AND id < {start + K} AND id % 2 = 0")
    world.sql(f"UPDATE {{src}} SET id = id + {KEY_SHIFT} WHERE id % 50 = 7")

    before_merge = world.version(world.source)
    merge_rows = generate(
        spark.range(0, N).where("id % 9 = 4").union(spark.range(start + K, start + 2 * K)),
        "merged_",
    )
    merge_rows.createOrReplaceTempView("hf_scale_merge_rows")
    world.sql(
        "MERGE INTO {src} t USING hf_scale_merge_rows s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET t.name = s.name, t.amount = s.amount "
        "WHEN NOT MATCHED THEN INSERT *"
    )
    spark.catalog.dropTempView("hf_scale_merge_rows")
    # The MERGE inserted the rows whose id was not in the source before it.
    world.appended.append(
        merge_rows.join(world.snapshot(world.source, before_merge), "id", "left_anti")
    )

    if world.run(problems):
        check_all(world, problems)
    report(problems)


def test_05_rerun_after_lost_progress_changes_nothing(world: World) -> None:
    """
    A load that wrote its target but not handuflow.sourceVersion is run again: no
    target may gain, lose or change a row.
    """
    problems: list[str] = []
    assert len(world.loaded_versions) >= 2, "needs the earlier tests to have loaded"
    previous = world.loaded_versions[-2]
    before = {feed: world.data_version(world.target(feed)) for feed in FEEDS}
    for feed in FEEDS:
        world.set_property(world.target(feed), "handuflow.sourceVersion", str(previous))

    if world.run(problems):
        for feed in FEEDS:
            table = world.target(feed)
            old = world.snapshot(table, before[feed])
            new = world.spark.table(table)
            if feed == "scd2":
                columns = ["__x_valid_from", "__x_valid_to", "__x_is_current", "__x_is_deleted"]
                old = old.select("*", *[old[c].alias(f"_o_{c}") for c in columns])
                new = new.select("*", *[new[c].alias(f"_o_{c}") for c in columns])
            compare(f"{feed} re-run", old, new, problems)
        check_all(world, problems)
    report(problems)


def test_06_added_column_and_more_changes(world: World) -> None:
    """A column added to the source reaches every target; old rows hold NULL there."""
    problems: list[str] = []
    spark = world.spark
    world.sql("ALTER TABLE {src} ADD COLUMNS (extra STRING)")
    world.sql("UPDATE {src} SET extra = CONCAT('x_', id) WHERE id % 25 = 0")
    world.sql("DELETE FROM {src} WHERE id % 33 = 8")
    start = N + M + 2 * K
    world.insert(
        generate(spark.range(start, start + M), "c6_").selectExpr(
            "*", "CONCAT('new_', id) AS extra"
        )
    )

    if world.run(problems):
        check_all(world, problems)
    report(problems)


def test_07_second_unchanged_run_after_schema_change(world: World) -> None:
    """No source change after a schema change: nothing is written, data still matches."""
    problems: list[str] = []
    before = {feed: world.data_version(world.target(feed)) for feed in FEEDS}

    if world.run(problems):
        for feed, version in before.items():
            after = world.data_version(world.target(feed))
            if after != version:
                problems.append(f"{feed}: target moved from version {version} to {after}")
        check_all(world, problems)
    report(problems)


def test_08_source_row_count_sanity(world: World) -> None:
    """The scenario really ran at scale (guards against a misconfigured HF_SCALE_ROWS)."""
    count = world.spark.table(world.source).count()
    assert count > N, f"source has {count} rows, expected more than {N}"
