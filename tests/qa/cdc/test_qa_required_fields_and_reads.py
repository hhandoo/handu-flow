"""enforce_schema's nullable: false, text limits lifted in the source, and reads that decide.

docs/load-types.md and docs/CONFIGURATION.md: a NULL in a field with ``nullable: false``
fails the load before the target is written, for every load type.
"""

from __future__ import annotations

from typing import Any

import pytest
from delta.tables import DeltaTable
from hf_qa_helpers import World, latest_version, table_property

from handuflow.data_flow_manager.dataclass.enforce_schema import EnforceSchema
from handuflow.data_flow_manager.dataclass.schema_field import SchemaField
from handuflow.data_flow_manager.load_strategy.append_load import AppendLoadStrategy
from handuflow.data_flow_manager.load_strategy.base import LoadStrategy
from handuflow.data_flow_manager.load_strategy.full_load import FullLoadStrategy
from handuflow.platform.exceptions import DataFlowError, LoadErrors

KEYED = ("INCREMENTAL_CDC", "SCD_TYPE_2")
ALL = ("FULL_LOAD", "APPEND_LOAD", *KEYED)


def _schema(nullable: bool = False) -> EnforceSchema:
    return EnforceSchema(
        type="struct",
        fields=[
            SchemaField(name="id", type="integer"),
            SchemaField(name="X", type="string", nullable=nullable),  # the source has x
        ],
    )


def _rows(world: World, table: str, columns: str = "*") -> list[str]:
    return sorted(str(tuple(r)) for r in world.spark.table(table).selectExpr(columns).collect())


def _current(world: World, load_type: str) -> list[str]:
    where = "__x_is_current" if load_type == "SCD_TYPE_2" else "true"
    return sorted(
        str(tuple(r))
        for r in world.spark.table(world.tgt()).where(where).select("id", "x").collect()
    )


def _refused(world: World, load_type: str) -> None:
    with pytest.raises(DataFlowError) as caught:
        world.load(load_type, enforce_schema=_schema())
    assert caught.value.code == LoadErrors.ENFORCE_SCHEMA_MISMATCH.code
    assert "nullable: false" in caught.value.context["reason"]
    assert caught.value.context["columns"] == ["X"]


@pytest.mark.parametrize("load_type", ALL)
def test_a_null_in_a_required_field_of_the_first_load(world: World, load_type: str) -> None:
    """It was loaded as NULL: nullable: false only described the column."""

    world.create_source("id INT, x STRING", [(1, "a"), (2, None)])
    _refused(world, load_type)
    assert not world.spark.catalog.tableExists(world.tgt())
    world.sql(f"UPDATE {world.src()} SET x = 'b' WHERE id = 2")
    if load_type == "APPEND_LOAD":  # an append feed does not take corrections
        return
    world.load(load_type, enforce_schema=_schema())
    assert _current(world, load_type) == ["(1, 'a')", "(2, 'b')"]


@pytest.mark.parametrize("load_type", ALL)
def test_a_null_in_a_required_field_of_a_later_load(world: World, load_type: str) -> None:
    world.create_source("id INT, x STRING", [(1, "a")])
    world.load(load_type, enforce_schema=_schema())
    before = _rows(world, world.tgt())
    loaded = table_property(world.spark, world.tgt(), "handuflow.sourceVersion")
    world.insert("id INT, x STRING", [(2, "b"), (3, None)])
    _refused(world, load_type)
    assert _rows(world, world.tgt()) == before  # not even the good row of the range
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == loaded


@pytest.mark.parametrize("load_type", KEYED)
@pytest.mark.parametrize("comparison", [False, True])
def test_a_null_that_is_not_loaded_is_not_refused(
    world: World, load_type: str, comparison: bool
) -> None:
    """A deleted row, and a NULL corrected within the same range."""

    world.create_source("id INT, x STRING", [(1, "a"), (2, "b"), (3, None)])
    world.load(load_type, enforce_schema=_schema(nullable=True))
    world.insert("id INT, x STRING", [(4, None)])
    world.sql(f"DELETE FROM {world.src()} WHERE id = 3")
    world.sql(f"UPDATE {world.src()} SET x = 'd' WHERE id = 4")
    if comparison:
        world.sql(
            f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
            "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
        )
    world.load(load_type, enforce_schema=_schema())
    assert _current(world, load_type) == ["(1, 'a')", "(2, 'b')", "(4, 'd')"]


@pytest.mark.parametrize(
    ("load_type", "old"),
    [("APPEND_LOAD", "CHAR(3)")] + [(t, "VARCHAR(3)") for t in ("APPEND_LOAD", *KEYED)],
)
def test_a_text_column_whose_limit_was_lifted(world: World, load_type: str, old: str) -> None:
    """The target kept the limit after the source became STRING, and every run failed."""

    source = world.create_source(f"id INT, x {old}, y VARCHAR(3)")
    world.sql(f"INSERT INTO {source} VALUES (1, 'abc', 'abc')")
    world.load(load_type)
    world.sql(f"ALTER TABLE {source} ALTER COLUMN x TYPE STRING")
    world.sql(f"INSERT INTO {source} VALUES (2, 'abcdefgh', 'b')")
    world.load(load_type)
    assert _current(world, load_type) == ["(1, 'abc')", "(2, 'abcdefgh')"]
    fields = {f.name: f.metadata for f in world.spark.table(world.tgt()).schema.fields}
    assert not fields["x"].get("__CHAR_VARCHAR_TYPE_STRING")
    assert fields["y"]["__CHAR_VARCHAR_TYPE_STRING"] == "varchar(3)"  # as in the source


@pytest.mark.parametrize("load_type", ["APPEND_LOAD", *KEYED])
def test_a_limit_the_owner_gave_the_target_stays(world: World, load_type: str) -> None:
    """The source never had a limit: longer values are refused, as the owner wants."""

    source = world.create_source("id INT, x STRING", [(1, "abc")])
    world.load(load_type)
    # As the owner would create it: the same table, with a limit on x.
    world.sql(f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
    world.sql(f"ALTER TABLE {world.tgt()} DROP COLUMN x")
    world.sql(f"ALTER TABLE {world.tgt()} ADD COLUMN x VARCHAR(5)")
    world.sql(f"UPDATE {world.tgt()} SET x = 'abc'")
    before = _rows(world, world.tgt())
    world.sql(f"INSERT INTO {source} VALUES (2, 'abcdefgh')")
    with pytest.raises(Exception, match="LIMIT"):
        world.load(load_type)
    assert _rows(world, world.tgt()) == before


@pytest.mark.parametrize("load_type", KEYED)
def test_a_limit_lifted_under_enforce_schema(world: World, load_type: str) -> None:
    source = world.create_source("id INT, x VARCHAR(3)")
    world.sql(f"INSERT INTO {source} VALUES (1, 'abc')")
    world.load(load_type)
    world.sql(f"ALTER TABLE {source} ALTER COLUMN x TYPE STRING")
    world.sql(f"INSERT INTO {source} VALUES (2, 'abcdefgh')")
    world.load(load_type, enforce_schema=_schema())
    assert _current(world, load_type) == ["(1, 'abc')", "(2, 'abcdefgh')"]


def _unreadable(monkeypatch: pytest.MonkeyPatch, *, times: int = 10**6) -> list[int]:
    """Make the next reads of a Delta history fail as a store that does not answer."""

    calls: list[int] = []
    real = DeltaTable.history

    def history(self: DeltaTable, limit: int | None = None) -> Any:
        calls.append(1)
        if len(calls) <= times:
            raise OSError("the store does not answer")
        return real(self, limit)

    monkeypatch.setattr(DeltaTable, "history", history)
    return calls


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "INCREMENTAL_CDC"])
def test_an_unreadable_history_is_not_a_source_without_versions(
    world: World, monkeypatch: pytest.MonkeyPatch, load_type: str
) -> None:
    """Every error counted as "no version": a reload, or CHANGE_FEED_NOT_ENABLED."""

    world.create_source("id INT, x STRING", [(1, "a")])
    world.load(load_type)
    version = latest_version(world.spark, world.tgt())
    with monkeypatch.context() as patch:
        _unreadable(patch)
        with pytest.raises(DataFlowError) as caught:
            world.load(load_type)
    assert caught.value.code == LoadErrors.SOURCE_UNREADABLE.code
    assert "does not answer" in str(caught.value.__cause__)
    assert latest_version(world.spark, world.tgt()) == version


def test_progress_that_cannot_be_recorded_fails_the_load(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The properties were left out silently, and the load reported success."""

    world.create_source("id INT, x STRING", [(1, "a")])
    world.load("FULL_LOAD")
    world.insert("id INT, x STRING", [(2, "b")])
    real = FullLoadStrategy._read_delta_version

    def fails_for_the_target(self: LoadStrategy, table: Any) -> int:
        if table.name == "tgt":
            raise OSError("the store does not answer")
        return real(self, table)

    with monkeypatch.context() as patch:
        patch.setattr(FullLoadStrategy, "_read_delta_version", fails_for_the_target)
        with pytest.raises(OSError, match="does not answer"):
            world.load("FULL_LOAD")
    world.load("FULL_LOAD")
    assert _current(world, "FULL_LOAD") == ["(1, 'a')", "(2, 'b')"]


@pytest.mark.parametrize("load_type", ALL)
def test_a_load_that_succeeded_stays_one_when_its_version_cannot_be_read(
    world: World, monkeypatch: pytest.MonkeyPatch, load_type: str
) -> None:
    from handuflow.data_flow_manager.load_strategy import base

    world.create_source("id INT, x STRING", [(1, "a")])
    real = base.LoadStrategy._loaded_target_version

    def store_is_gone(self: LoadStrategy) -> int | None:
        with monkeypatch.context() as patch:
            _unreadable(patch)
            return real(self)

    monkeypatch.setattr(base.LoadStrategy, "_loaded_target_version", store_is_gone)
    result = world.load(load_type)
    assert result.target_version is None and result.records_written == 1
    assert _current(world, load_type) == ["(1, 'a')"]


@pytest.mark.parametrize("name", ["view", "missing", "parquet", "no_such_database.t"])
def test_a_name_without_a_delta_table_has_no_version(world: World, name: str) -> None:
    from handuflow.dataclasses.address import Address

    world.create_source("id INT", [(1,)])
    world.sql(f"CREATE VIEW {world.src('view')} AS SELECT * FROM {world.src()}")
    world.sql(f"CREATE TABLE {world.src('parquet')} (id INT) USING parquet")
    strategy = FullLoadStrategy(world.manifest("FULL_LOAD"), world.context())
    namespace, table = ("no_such_database", "t") if "." in name else (world.source_db, name)
    assert strategy._read_delta_version(Address(None, (namespace,), table, "delta")) == -1


def test_the_metrics_of_a_commit_are_read_from_the_newest_commits(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The whole history of the target was read after every load, however long it is."""

    table = world.create_source("id INT", [(1,)])
    for index in range(20):
        world.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('n' = '{index}')")
    manifest = world.manifest("APPEND_LOAD")
    strategy = AppendLoadStrategy(manifest, world.context())
    limits: list[int | None] = []
    real = DeltaTable.history

    def history(self: DeltaTable, limit: int | None = None) -> Any:
        limits.append(limit)
        return real(self, limit)

    monkeypatch.setattr(DeltaTable, "history", history)
    source = manifest.source_address
    assert strategy._commit_metrics(source, 21) == {}
    assert limits == [16]
    metrics = strategy._commit_metrics(source, 1)
    assert metrics is not None and metrics["numOutputRows"] == "1"
    assert limits == [16, 16, 64]
    assert strategy._commit_metrics(source, 99) is None
    assert None not in limits


def test_the_scd2_time_check_skips_the_files_of_old_history(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """It read the validity columns of every version ever loaded, on every run."""

    from handuflow.data_flow_manager.load_strategy.scd_type_2 import SCDType2Strategy

    world.create_source("id INT, x STRING", [(1, "a")])
    world.load("SCD_TYPE_2")
    for index in range(3):
        world.insert("id INT, x STRING", [(index + 2, "b")])
        world.load("SCD_TYPE_2")
    read: list[int] = []
    frame_type = type(world.spark.table(world.tgt()))
    real_check = SCDType2Strategy._check_load_time_after_target
    real_collect = frame_type.collect

    def collect(frame: Any) -> Any:
        execution = frame._jdf.queryExecution()
        rows = real_collect(frame)
        plan = execution.executedPlan()
        if plan.getClass().getSimpleName() == "AdaptiveSparkPlanExec":
            plan = plan.executedPlan()
        leaves = plan.collectLeaves()
        for index in range(leaves.size()):
            leaf = leaves.apply(index)
            if "FileSourceScan" in leaf.getClass().getSimpleName():
                read.append(int(leaf.selectedPartitions().totalNumberOfFiles()))
        return rows

    def check(self: Any, context: Any) -> None:
        # Every query of the check itself, not one the test builds.
        with monkeypatch.context() as patch:
            patch.setattr(frame_type, "collect", collect)
            real_check(self, context)

    monkeypatch.setattr(SCDType2Strategy, "_check_load_time_after_target", check)
    world.insert("id INT, x STRING", [(9, "z")])
    world.load("SCD_TYPE_2")
    assert read and set(read) == {0}


@pytest.mark.parametrize("new", ["STRING", "VARCHAR(3)", "VARCHAR(10)"])
@pytest.mark.parametrize("load_type", KEYED)
def test_a_char_key_that_stops_being_padded(world: World, load_type: str, new: str) -> None:
    """The update came in as a second row for the key and the delete was lost, silently."""

    source = world.create_source("id CHAR(3), x STRING")
    world.sql(f"INSERT INTO {source} VALUES ('a', '1'), ('b', '1'), ('c', '1')")
    world.load(load_type)
    world.sql(f"ALTER TABLE {source} ALTER COLUMN id TYPE {new}")
    world.sql(f"UPDATE {source} SET x = '2' WHERE id = 'a'")
    world.sql(f"DELETE FROM {source} WHERE id = 'b'")
    before = _rows(world, world.tgt())
    with pytest.raises(DataFlowError) as caught:
        world.load(load_type)
    assert caught.value.code == LoadErrors.SCHEMA_CHANGE_INCOMPATIBLE.code
    assert "column id: CHAR(3) became" in caught.value.context["changes"][0]
    assert _rows(world, world.tgt()) == before
    world.sql(
        f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
        "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
    )
    world.load(load_type)
    assert _current(world, load_type) == ["('a', '2')", "('c', '1')"]
    # And from there on by the change feed again.
    world.sql(f"UPDATE {source} SET x = '3' WHERE id = 'c'")
    world.sql(f"DELETE FROM {source} WHERE id = 'a'")
    world.load(load_type)
    assert _current(world, load_type) == ["('c', '3')"]


@pytest.mark.parametrize("load_type", ["APPEND_LOAD", *KEYED])
def test_a_shorter_limit_of_the_owner_stays(world: World, load_type: str) -> None:
    """The target took over the source's longer limit, which the source always had."""

    source = world.create_source("id INT, x VARCHAR(10)")
    world.sql(f"INSERT INTO {source} VALUES (1, 'abc')")
    world.load(load_type)
    world.sql(f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
    world.sql(f"ALTER TABLE {world.tgt()} DROP COLUMN x")
    world.sql(f"ALTER TABLE {world.tgt()} ADD COLUMN x VARCHAR(5)")
    world.sql(f"UPDATE {world.tgt()} SET x = 'abc'")
    before = _rows(world, world.tgt())
    world.sql(f"INSERT INTO {source} VALUES (2, 'abcdefgh')")
    with pytest.raises(Exception, match="LIMIT"):
        world.load(load_type)
    assert _rows(world, world.tgt()) == before


@pytest.mark.parametrize("load_type", ALL)
def test_a_partition_column_with_a_dot_in_its_name(world: World, load_type: str) -> None:
    """The first load failed: the name was quoted twice."""

    source = world.create_source("id INT, `a.b` STRING")
    world.sql(f"INSERT INTO {source} VALUES (1, 'x'), (2, 'y')")
    world.load(load_type, partition_columns=["a.b"])
    detail = world.spark.sql(f"DESCRIBE DETAIL {world.tgt()}").first()
    assert detail is not None and detail["partitionColumns"] == ["a.b"]
    assert _rows(world, world.tgt(), "concat(id, `a.b`) v") == ["('1x',)", "('2y',)"]


def test_a_required_field_with_an_apostrophe_is_named(world: World) -> None:
    world.create_source("id INT, `it's` STRING", [(1, None)])
    schema = EnforceSchema(
        type="struct",
        fields=[
            SchemaField(name="id", type="integer"),
            SchemaField(name="it's", type="string", nullable=False),
        ],
    )
    with pytest.raises(DataFlowError) as caught:
        world.load("FULL_LOAD", enforce_schema=schema)
    assert caught.value.context["columns"] == ["it's"]
