"""A source that another writer overwrites with a new partitioning, between two loads.

Delta 4.1 and 4.2 read the change feed of the commits before it with the partitioning after
it, and return NULL for the partition columns without an error; 4.5 refuses such a range.
Found with Delta 4.2 on 2026-12-26.
"""

from __future__ import annotations

import pytest
from hf_qa_helpers import World, latest_version
from hf_qa_tracker_helpers import SCHEMA, Tracker, goose_bay, row, text  # noqa: F401
from test_qa_source_older_than_retention import age

from handuflow.data_flow_manager.lease import REWRITE_MARK, is_rewrite_commit
from handuflow.data_flow_manager.load_strategy.incremental import IncrementalLoadStrategy

KEYED = ["INCREMENTAL_CDC", "SCD_TYPE_2"]
MARK = f"handuflow:other-run:01234567-89ab-cdef-0123-456789abcdef{REWRITE_MARK}"


def repartition(world: World, *columns: str, mark: str | None = None) -> None:
    """Overwrite the source with its own rows, partitioned by ``columns``."""

    writer = world.spark.table(world.src()).write.format("delta").mode("overwrite")
    writer = writer.option("overwriteSchema", "true")
    if mark is not None:
        writer = writer.option("userMetadata", mark)
    (writer.partitionBy(*columns) if columns else writer).saveAsTable(world.src())


def started(world: World, load_type: str, before: tuple[str, ...]) -> Tracker:
    world.create_source(SCHEMA)
    repartition(world, *before)
    run = Tracker(world, load_type)
    run.commit(f"INSERT INTO {world.src()} VALUES {row(1)}, {row(2, '62')}, {row(3, '63')}")
    run.load()
    return run


@pytest.mark.parametrize("load_type", KEYED)
@pytest.mark.parametrize(
    ("before", "after"),
    [((), ("name",)), (("name",), ()), (("name",), ("n",)), ((), ("id",)), (("id",), ())],
    ids=["new", "removed", "another", "new_by_key", "removed_by_key"],
)
def test_changes_on_both_sides(
    world: World, load_type: str, before: tuple[str, ...], after: tuple[str, ...]
) -> None:
    src = world.src()
    run = started(world, load_type, before)
    run.commit(f"INSERT INTO {src} VALUES {row(4, '64')}")
    run.commit(f"UPDATE {src} SET name = {text('65')} WHERE id = 1")
    run.commit(f"DELETE FROM {src} WHERE id = 2")
    repartition(world, *after)
    run.commit(f"INSERT INTO {src} VALUES {row(5, '66')}")
    run.load()
    run.commit(f"UPDATE {src} SET n = 7 WHERE id = 4")
    run.load()


def test_two_new_partitionings_in_one_range(world: World) -> None:
    run = started(world, "INCREMENTAL_CDC", ())
    for number, columns in ((4, ("name",)), (5, ("n",))):
        run.commit(f"INSERT INTO {world.src()} VALUES {row(number, '64')}")
        repartition(world, *columns)
    run.commit(f"INSERT INTO {world.src()} VALUES {row(6, '66')}")
    run.load()


def test_a_new_partitioning_older_than_the_retention(world: World) -> None:
    """Exact, or refused with nothing changed. Never a NULL."""

    run = started(world, "INCREMENTAL_CDC", ())
    old = run.commit(f"INSERT INTO {world.src()} VALUES {row(4, '64')}")
    repartition(world, "name")
    run.commit(f"INSERT INTO {world.src()} VALUES {row(5, '65')}")
    age(world, old)
    run.load({"HF-LOAD-012"})


def test_an_append_load_after_another_writer_is_refused(world: World) -> None:
    run = started(world, "APPEND_LOAD", ())
    run.commit(f"INSERT INTO {world.src()} VALUES {row(4, '64')}", "id = 4")
    repartition(world, "name")
    assert run.load({"HF-LOAD-012"}) == "HF-LOAD-012"


@pytest.mark.parametrize(("before", "after"), [((), ("name",)), (("name",), ())])
def test_an_append_load_after_handuflow_did_it(
    world: World, before: tuple[str, ...], after: tuple[str, ...]
) -> None:
    assert is_rewrite_commit(MARK)
    run = started(world, "APPEND_LOAD", before)
    run.commit(f"INSERT INTO {world.src()} VALUES {row(4, '64')}", "id = 4")
    repartition(world, *after, mark=MARK)
    run.commit(f"INSERT INTO {world.src()} VALUES {row(5, '65')}", "id = 5")
    run.load()


@pytest.mark.parametrize("load_type", ["APPEND_LOAD", *KEYED])
@pytest.mark.parametrize(("before", "after"), [((), ("name",)), (("name",), ())])
def test_a_new_partitioning_while_the_load_runs(
    world: World,
    monkeypatch: pytest.MonkeyPatch,
    load_type: str,
    before: tuple[str, ...],
    after: tuple[str, ...],
) -> None:
    """After the load chose its source version: Delta 4.2 returned NULL for the column."""

    run = started(world, load_type, before)
    run.commit(f"INSERT INTO {world.src()} VALUES {row(4, '64')}", "id = 4")
    version = latest_version(world.spark, world.src())
    change_set = IncrementalLoadStrategy._incremental_change_set

    def during(self: IncrementalLoadStrategy, *args: object) -> object:
        repartition(world, *after)
        return change_set(self, *args)  # type: ignore[arg-type]

    monkeypatch.setattr(IncrementalLoadStrategy, "_incremental_change_set", during)
    result = world.load(load_type, run_id="run-2")
    assert (result.source_version, result.load_mode) == (version, "INCREMENTAL")
    run.loads = 2
    run.verify(version, False, result.load_mode)


@pytest.mark.parametrize("repartitioned", [False, True])
def test_an_append_load_right_after_a_system_restore(world: World, repartitioned: bool) -> None:
    """The RESTORE is the newest commit: the rows it took back were appended all the same."""

    run = started(world, "APPEND_LOAD", ())
    kept = run.commit(f"INSERT INTO {world.src()} VALUES {row(4, '64')}", "id = 4")
    world.sql(f"INSERT INTO {world.src()} VALUES {row(5, '65')}")
    if repartitioned:
        repartition(world, "name", mark=MARK)
    setting = "spark.databricks.delta.commitInfo.userMetadata"
    world.spark.conf.set(setting, "handuflow:restore")
    try:
        world.sql(f"RESTORE TABLE {world.src()} TO VERSION AS OF {kept}")
    finally:
        world.spark.conf.unset(setting)
    run.load()
    run.commit(f"INSERT INTO {world.src()} VALUES {row(5, '66')}", "id = 5")
    run.load()
