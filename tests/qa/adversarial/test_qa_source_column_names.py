"""Column names that Delta allows only with column mapping (a space or one of ,;{}()=).

The staging table and the target are tables of their own: they need the mapping too.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from hf_qa_helpers import World, assert_same_rows, table_rows

from handuflow.data_flow_manager.load_strategy.base import LoadStrategy

MAPPED = "TBLPROPERTIES ('delta.columnMapping.mode' = 'name', delta.enableChangeDataFeed = true)"
LOAD_TYPES = ["FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]


def key_of(load_type: str, name: str) -> dict[str, str]:
    return {"primary_key": name} if load_type in ("INCREMENTAL_CDC", "SCD_TYPE_2") else {}


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_a_source_with_such_names(world: World, load_type: str) -> None:
    src = world.src()
    world.sql(
        f"CREATE TABLE {src} (`customer id` INT, `a,b;c{{}}()=` STRING, "
        f"s STRUCT<`x y`: INT>) USING DELTA {MAPPED}"
    )
    for run in range(2):
        world.sql(f"INSERT INTO {src} VALUES ({run}, 'v{run}', named_struct('x y', {run}))")
        assert world.load(
            load_type, run_id=f"run-{run}", **key_of(load_type, "customer id")
        ).success
        assert_same_rows(
            table_rows(world.spark, src),
            table_rows(world.spark, world.tgt()),
            ["customer id", "a,b;c{}()=", "s"],
            label=load_type,
        )


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_such_a_column_arrives_later(world: World, load_type: str) -> None:
    src = world.src()
    world.sql(f"CREATE TABLE {src} (id INT) USING DELTA {MAPPED}")
    world.sql(f"INSERT INTO {src} VALUES (1)")
    assert world.load(load_type, run_id="run-1", **key_of(load_type, "id")).success
    world.sql(f"ALTER TABLE {src} ADD COLUMN `customer name` STRING")
    world.sql(f"INSERT INTO {src} VALUES (2, 'b')")
    for run in ("run-2", "run-3"):
        assert world.load(load_type, run_id=run, **key_of(load_type, "id")).success
    assert_same_rows(
        table_rows(world.spark, src),
        table_rows(world.spark, world.tgt()),
        ["id", "customer name"],
        label=load_type,
    )


def test_other_tables_do_not_get_the_mapping(world: World) -> None:
    world.create_source("id INT, name STRING", [(1, "a")])
    assert world.load("FULL_LOAD", run_id="run-1").success
    properties = world.spark.sql(f"DESCRIBE DETAIL {world.tgt()}").first()["properties"]
    assert "delta.columnMapping.mode" not in properties


FEED_DEFAULT = "spark.databricks.delta.properties.defaults.enableChangeDataFeed"


@pytest.fixture
def feed_by_default(world: World) -> Iterator[None]:
    """The session default the user guide advises for feeds that read another feed's target."""

    world.spark.conf.set(FEED_DEFAULT, "true")
    yield
    world.spark.conf.unset(FEED_DEFAULT)


def target_properties(world: World) -> dict[str, str]:
    row = world.spark.sql(f"DESCRIBE DETAIL {world.tgt()}").first()
    assert row is not None
    return dict(row["properties"])


@pytest.mark.usefixtures("feed_by_default")
@pytest.mark.parametrize("later", [False, True], ids=["from_the_start", "later"])
@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_with_the_change_feed_on_by_default(world: World, load_type: str, later: bool) -> None:
    src = world.src()
    name = "" if later else ", `customer name` STRING"
    world.sql(f"CREATE TABLE {src} (id INT{name}) USING DELTA {MAPPED}")
    world.sql(f"INSERT INTO {src} VALUES (1{'' if later else ', NULL'})")
    assert world.load(load_type, run_id="run-1", **key_of(load_type, "id")).success
    if later:
        world.sql(f"ALTER TABLE {src} ADD COLUMN `customer name` STRING")
    world.sql(f"INSERT INTO {src} VALUES (2, 'b')")
    for run in ("run-2", "run-3"):
        assert world.load(load_type, run_id=run, **key_of(load_type, "id")).success
    assert target_properties(world)["delta.enableChangeDataFeed"] == "true"
    assert_same_rows(
        table_rows(world.spark, src),
        table_rows(world.spark, world.tgt()),
        ["id", "customer name"],
        label=load_type,
    )


@pytest.mark.usefixtures("feed_by_default")
@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_a_run_that_stopped_before_the_change_feed_was_on(
    world: World, load_type: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = world.src()
    world.sql(f"CREATE TABLE {src} (id INT, `a b` INT) USING DELTA {MAPPED}")
    world.sql(f"INSERT INTO {src} VALUES (1, 1)")
    with monkeypatch.context() as patch:
        patch.setattr(LoadStrategy, "_finish_creation", lambda self, target, state: state)
        assert world.load(load_type, run_id="run-1", **key_of(load_type, "id")).success
    assert target_properties(world)["delta.enableChangeDataFeed"] == "false"
    assert world.load(load_type, run_id="run-2", **key_of(load_type, "id")).success
    assert target_properties(world)["delta.enableChangeDataFeed"] == "true"
    assert len(table_rows(world.spark, world.tgt())) == 1


@pytest.mark.parametrize("existing", [False, True], ids=["new_target", "existing_target"])
@pytest.mark.parametrize("name", ["sales region", "sales-region", "größe", "2nd"])
@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_partitioned_by_such_a_column(
    world: World, load_type: str, name: str, existing: bool
) -> None:
    src = world.src()
    world.sql(f"CREATE TABLE {src} (id INT, `{name}` STRING) USING DELTA {MAPPED}")
    world.sql(f"INSERT INTO {src} VALUES (1, 'x'), (2, 'y')")
    if existing:
        assert world.load(load_type, run_id="run-1", **key_of(load_type, "id")).success
        world.sql(f"INSERT INTO {src} VALUES (3, 'z')")
    for run in ("run-2", "run-3"):
        assert world.load(
            load_type, run_id=run, partition_columns=[name], **key_of(load_type, "id")
        ).success
    detail = world.spark.sql(f"DESCRIBE DETAIL {world.tgt()}").first()
    assert detail is not None and detail["partitionColumns"] == [name]
    assert_same_rows(
        table_rows(world.spark, src),
        table_rows(world.spark, world.tgt()),
        ["id", name],
        label=load_type,
    )


def test_a_partition_column_in_backticks(world: World) -> None:
    """Up to 1.0.1 such a name worked only in backticks; those feeds keep working."""

    src = world.src()
    world.sql(f"CREATE TABLE {src} (id INT, `sales-region` STRING, r INT) USING DELTA")
    world.sql(f"INSERT INTO {src} VALUES (1, 'x', 1)")
    columns = ["`sales-region`", " r "]
    for run in ("run-1", "run-2"):
        assert world.load("FULL_LOAD", run_id=run, partition_columns=columns).success
        world.sql(f"INSERT INTO {src} VALUES (2, 'y', 2)")
    detail = world.spark.sql(f"DESCRIBE DETAIL {world.tgt()}").first()
    assert detail is not None and detail["partitionColumns"] == ["sales-region", "r"]
