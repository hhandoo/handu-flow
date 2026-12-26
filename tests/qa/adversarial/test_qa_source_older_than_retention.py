"""A source version older than delta.deletedFileRetentionDuration (7 days unless set).

Delta refuses to read it, by time travel and as the start of a change feed, although no file
is gone. Regression for the QA finding R-1 of 2026-12-25.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

import pytest
from hf_qa_helpers import World, latest_version
from hf_qa_tracker_helpers import (
    ALL,
    FE,
    FF,
    SCHEMA,
    Tracker,
    goose_bay,  # noqa: F401 - autouse fixture
    row,
    set_property,
    text,
)

from handuflow.data_flow_manager.driver_commit import DriverCommitUnavailable
from handuflow.data_flow_manager.load_strategy import incremental
from handuflow.platform.exceptions import DataFlowError

DAYS = 8  # one more than Delta's default delta.deletedFileRetentionDuration


def age(world: World, upto: int) -> None:
    """Make the source's commits 0..upto eight days old: Delta takes a commit's time from
    its log file. No data, change or log file is removed; nothing was vacuumed."""

    location = world.spark.sql(f"DESCRIBE DETAIL {world.src()}").first()["location"]
    log = Path(location.removeprefix("file://").removeprefix("file:")) / "_delta_log"
    then = time.time() - DAYS * 86_400
    for version in range(upto + 1):
        stamp = then + version
        os.utime(log / f"{version:020d}.json", (stamp, stamp))
    world.spark.sparkContext._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()


def beyond_retention(world: World, version: int) -> bool:
    """Whether Delta refuses to read ``version`` for its age (the premise)."""

    try:
        world.spark.read.format("delta").option("versionAsOf", version).table(world.src()).count()
    except Exception as error:  # noqa: BLE001
        return "BEYOND_DELETED_FILE_RETENTION_DURATION" in str(error)
    return False


def paused_feed(world: World, load_type: str) -> Tracker:
    """Loaded, one insert, eight days without a run, one more insert."""

    world.create_source(SCHEMA)
    src = world.src()
    run = Tracker(world, load_type)
    run.commit(f"INSERT INTO {src} VALUES {row(1)}, {row(2)}")
    run.load()
    old = run.commit(f"INSERT INTO {src} VALUES {row(10)}", "id = 10")
    run.commit(f"INSERT INTO {src} VALUES {row(11)}", "id = 11")
    age(world, old)
    assert beyond_retention(world, old), "Delta reads the old version: no premise"
    return run


def refused_then_recovers(run: Tracker) -> None:
    assert run.load({"HF-LOAD-012"}) == "HF-LOAD-012"
    assert "delta.deletedFileRetentionDuration" in run.refusal
    # As the message says: both in one command (Delta checks the pair within one command).
    run.world.sql(
        f"ALTER TABLE {run.world.src()} SET TBLPROPERTIES ("
        "'delta.logRetentionDuration' = 'interval 45 days', "
        "'delta.deletedFileRetentionDuration' = 'interval 45 days')"
    )
    run.load()


@pytest.mark.parametrize("load_type", ALL)
def test_a_feed_that_did_not_run_for_eight_days(world: World, load_type: str) -> None:
    """Refused as CHANGE_FEED_UNAVAILABLE (never as "run the load again", which would not
    help) with the way out, and that way out loads exactly what is missing."""

    run = paused_feed(world, load_type)
    refused_then_recovers(run)


@pytest.mark.parametrize("load_type", ALL)
def test_its_snapshot_comparison(world: World, load_type: str) -> None:
    """The comparison needs the snapshot at L, which Delta refuses as well."""

    run = paused_feed(world, load_type)
    run.ask_for_comparison()
    refused_then_recovers(run)


def test_append_of_an_overwrite_eight_days_after_the_last_load(world: World) -> None:
    """Only the commit at L is old; the range L+1..V is one overwrite of today with the same
    (no) partitioning, which can only be told by reading the version at L."""

    world.create_source(SCHEMA)
    src = world.src()
    run = Tracker(world, "APPEND_LOAD")
    at_l = run.commit(f"INSERT INTO {src} VALUES {row(1)}, {row(2)}")
    run.load()
    run.commit(f"INSERT OVERWRITE {src} VALUES {row(1, n=5)}, {row(3)}", "true")
    age(world, at_l)
    assert beyond_retention(world, at_l), "Delta reads the version at L: no premise"
    refused_then_recovers(run)


def test_append_that_needs_the_files_of_an_old_last_loaded_version(world: World) -> None:
    """The feed of today's insert is readable, but the new row looks like the old one in it:
    only the files of the version at L tell them apart."""

    src = world.create_source("name STRING")
    world.sql(f"INSERT INTO {src} VALUES ({text(FE)})")
    at_l = latest_version(world.spark, src)
    assert world.load("APPEND_LOAD", run_id="run-1").success
    world.sql(f"INSERT INTO {src} VALUES ({text(FF)})")
    age(world, at_l)
    assert beyond_retention(world, at_l), "Delta reads the version at L: no premise"
    with pytest.raises(DataFlowError) as caught:
        world.load("APPEND_LOAD", run_id="run-2")
    assert caught.value.code == "HF-LOAD-012"
    assert "delta.deletedFileRetentionDuration" in str(caught.value)
    set_property(world, "delta.deletedFileRetentionDuration", "interval 30 days")
    assert world.load("APPEND_LOAD", run_id="run-3").success
    names = world.spark.table(world.tgt()).selectExpr("hex(CAST(name AS BINARY)) AS h").collect()
    assert sorted(r["h"] for r in names) == [FE, FF]


@pytest.mark.parametrize("load_type", ALL)
def test_a_source_that_changes_rarely(world: World, load_type: str) -> None:
    """Only the last loaded version is old; every change since is of today. Nothing is refused:
    no load needs the version at L for that."""

    world.create_source(SCHEMA)
    run = Tracker(world, load_type)
    at_l = run.commit(f"INSERT INTO {world.src()} VALUES {row(1)}, {row(2)}")
    run.load()
    run.commit(f"INSERT INTO {world.src()} VALUES {row(10)}", "id = 10")
    age(world, at_l)
    assert beyond_retention(world, at_l), "Delta reads the version at L: no premise"
    run.load()


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_a_source_that_is_overwritten_rarely(world: World, load_type: str) -> None:
    """An overwrite may change a type, so the schema at L is needed: the log still has it."""

    world.create_source(SCHEMA)
    src = world.src()
    run = Tracker(world, load_type)
    at_l = run.commit(f"INSERT INTO {src} VALUES {row(1)}, {row(2)}")
    run.load()
    run.commit(f"INSERT OVERWRITE {src} VALUES {row(1, n=5)}, {row(10)}", "true")
    age(world, at_l)
    assert beyond_retention(world, at_l), "Delta reads the version at L: no premise"
    run.load()


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_lost_padding_is_found_past_the_retention(world: World, load_type: str) -> None:
    """The check on CHAR(n) columns must still refuse, not pass, when the schema is that old."""

    src = world.create_source("id INT, x CHAR(3)")
    world.sql(f"INSERT INTO {src} VALUES (1, 'a')")
    at_l = latest_version(world.spark, src)
    assert world.load(load_type).success
    before = world.spark.table(world.tgt()).collect()
    world.sql(f"ALTER TABLE {src} ALTER COLUMN x TYPE STRING")
    age(world, at_l)
    assert beyond_retention(world, at_l), "Delta reads the version at L: no premise"
    with pytest.raises(DataFlowError) as caught:
        world.load(load_type)
    assert caught.value.code == "HF-LOAD-019"
    assert world.spark.table(world.tgt()).collect() == before


def test_without_deltas_own_classes_the_old_schema_is_refused(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Never "run the load again" (HF-LOAD-009), which would not help."""

    def unavailable(*_args: object) -> None:
        raise DriverCommitUnavailable("another Delta")

    monkeypatch.setattr(incremental, "schema_in_log", unavailable)
    world.create_source(SCHEMA)
    src = world.src()
    run = Tracker(world, "INCREMENTAL_CDC")
    at_l = run.commit(f"INSERT INTO {src} VALUES {row(1)}, {row(2)}")
    run.load()
    run.commit(f"INSERT OVERWRITE {src} VALUES {row(1, n=5)}, {row(3)}", "true")
    age(world, at_l)
    refused_then_recovers(run)
