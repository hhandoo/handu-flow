"""Staging replaced without rows, or losing files, at the exact points that matter.

An empty replacement has no foreign row to fail on (review finding, 2026-12-24): a first
load could create an empty target and record its source version, so the rows were never
loaded. The hooks sit on Spark's own writer calls, not on handu-flow's checks. The oracle
is the source.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import pytest
from delta.tables import DeltaMergeBuilder
from hf_lease_load_helpers import LOAD_TYPES, LeaseLoadRig
from pyspark.sql.readwriter import DataFrameWriter, DataFrameWriterV2

from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.data_flow_manager.load_strategy.base import LoadStrategy
from handuflow.platform.exceptions import DataFlowError, LoadErrors

ROWS = [(1, "a"), (2, "b"), (3, "c")]
LEASE = pytest.mark.parametrize("leased", [True, False], ids=["lease", "no_lease"])


def _staging(rig: LeaseLoadRig) -> str:
    (row,) = rig.spark.sql(f"SHOW TABLES IN {rig.staging_db}").collect()
    return f"{rig.staging_db}.{row['tableName']}"


def _empty_staging(rig: LeaseLoadRig, save: Callable[..., Any], kind: str) -> None:
    """What another run with nothing to stage does: drop and create, or overwrite."""

    staging = _staging(rig)
    empty = rig.spark.createDataFrame([], rig.spark.table(staging).schema)
    if kind == "recreated":
        rig.spark.sql(f"DROP TABLE {staging}")
    save(empty.write.format("delta").mode("overwrite"), staging)


def _files(rig: LeaseLoadRig, table: str) -> list[Path]:
    return [Path(unquote(urlparse(name).path)) for name in rig.spark.table(table).inputFiles()]


@LEASE
@pytest.mark.parametrize("kind", ["recreated", "overwritten"])
@pytest.mark.parametrize("moment", ["after_staging_write", "before_create"])
@pytest.mark.parametrize("load_type", ["FULL_LOAD", "INCREMENTAL_CDC"])
def test_a_first_load_never_creates_the_target_from_an_emptied_staging_table(
    rig: LeaseLoadRig,
    monkeypatch: pytest.MonkeyPatch,
    load_type: str,
    moment: str,
    kind: str,
    leased: bool,
) -> None:
    rig.create_source(ROWS)
    save, create = DataFrameWriter.saveAsTable, DataFrameWriterV2.create
    seen: list[str] = []

    def save_as_table(self: DataFrameWriter, name: str, *args: Any, **kwargs: Any) -> None:
        save(self, name, *args, **kwargs)
        if moment == "after_staging_write" and rig.staging_db in name and not seen:
            seen.append(name)
            _empty_staging(rig, save, kind)

    def create_table(self: DataFrameWriterV2) -> None:
        if moment == "before_create" and not seen:
            seen.append("create")
            _empty_staging(rig, save, kind)
        create(self)

    monkeypatch.setattr(DataFrameWriter, "saveAsTable", save_as_table)
    monkeypatch.setattr(DataFrameWriterV2, "create", create_table)

    result = (rig.leased_load if leased else rig.load)(load_type, "run-1")

    assert len(seen) == 1
    assert result.success
    assert rig.rows(rig.target, "id", "name") == ROWS
    assert rig.properties(rig.target)["handuflow.sourceVersion"] == str(
        rig.latest_version(rig.source)
    )


@LEASE
@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_an_existing_target_is_never_loaded_from_an_emptied_staging_table(
    rig: LeaseLoadRig, monkeypatch: pytest.MonkeyPatch, load_type: str, leased: bool
) -> None:
    """No commit of the target ever holds fewer rows than before the load."""
    rig.create_source(ROWS)
    load = rig.leased_load if leased else rig.load
    load(load_type, "run-1")
    before = rig.latest_version(rig.target)
    rig.insert([(4, "d")])
    original = LoadStrategy._target_prep
    seen: list[int] = []

    def target_prep(self: LoadStrategy) -> Any:
        prepared = original(self)
        if not seen:
            seen.append(1)
            _empty_staging(rig, DataFrameWriter.saveAsTable, "recreated")
        return prepared

    monkeypatch.setattr(LoadStrategy, "_target_prep", target_prep)

    assert load(load_type, "run-2").success

    assert seen == [1]
    assert rig.rows(rig.target, "id", "name") == [*ROWS, (4, "d")]
    for version in range(before, rig.latest_version(rig.target) + 1):
        count = rig.spark.sql(f"SELECT * FROM {rig.target} VERSION AS OF {version}").count()
        assert count >= len(ROWS), f"version {version} of the target holds {count} rows"


@LEASE
@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_a_merge_from_an_emptied_staging_table_records_no_progress(
    rig: LeaseLoadRig, monkeypatch: pytest.MonkeyPatch, load_type: str, leased: bool
) -> None:
    """Staging is emptied right before the MERGE runs: the next attempt starts from the
    progress of the first load, and merges the row."""
    rig.create_source(ROWS)
    load = rig.leased_load if leased else rig.load
    load(load_type, "run-1")
    first = rig.properties(rig.target)
    rig.insert([(4, "d")])
    execute = DeltaMergeBuilder.execute
    progress: list[dict[str, str]] = []

    def merge(self: DeltaMergeBuilder) -> Any:
        progress.append(rig.properties(rig.target))
        if len(progress) == 1:
            _empty_staging(rig, DataFrameWriter.saveAsTable, "recreated")
        return execute(self)

    monkeypatch.setattr(DeltaMergeBuilder, "execute", merge)

    assert load(load_type, "run-2").success

    assert progress == [first, first]
    assert rig.rows(rig.target, "id", "name") == [*ROWS, (4, "d")]


@LEASE
@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_a_missing_staging_file_fails_the_load_when_the_session_skips_missing_files(
    rig: LeaseLoadRig, monkeypatch: pytest.MonkeyPatch, load_type: str, leased: bool
) -> None:
    rig.create_source(ROWS)
    load = rig.leased_load if leased else rig.load
    load(load_type, "run-1")
    progress = rig.properties(rig.target)
    rig.insert([(4, "d")])
    original = LoadStrategy._target_prep

    def target_prep(self: LoadStrategy) -> Any:
        for file in _files(rig, _staging(rig)):
            file.unlink()
        return original(self)

    monkeypatch.setattr(LoadStrategy, "_target_prep", target_prep)
    rig.spark.conf.set("spark.sql.files.ignoreMissingFiles", "true")
    try:
        with pytest.raises(Exception):  # noqa: B017 - Spark's own missing-file error
            load(load_type, "run-2")
    finally:
        rig.spark.conf.unset("spark.sql.files.ignoreMissingFiles")

    assert rig.rows(rig.target, "id", "name") == ROWS
    assert rig.properties(rig.target) == progress


def test_a_partitioning_rewrite_never_skips_a_missing_target_file(rig: LeaseLoadRig) -> None:
    rig.create_source(ROWS)
    rig.load("INCREMENTAL_CDC", "run-1")
    rig.insert([(4, "d")])
    rig.load("INCREMENTAL_CDC", "run-2")
    version = rig.latest_version(rig.target)
    _files(rig, rig.target)[0].unlink()
    manifest = rig.manifest("INCREMENTAL_CDC")
    manifest = replace(manifest, feed_specs=replace(manifest.feed_specs, partition_columns=["id"]))
    strategy = STRATEGIES["INCREMENTAL_CDC"](manifest, rig.context("run-3"))
    rig.spark.conf.set("spark.sql.files.ignoreMissingFiles", "true")
    try:
        with pytest.raises(DataFlowError) as caught:
            strategy._enforce_partitioning(manifest.target_address)
    finally:
        rig.spark.conf.unset("spark.sql.files.ignoreMissingFiles")

    assert caught.value.code == LoadErrors.PARTITIONING_FAILED.code
    assert rig.latest_version(rig.target) == version


@pytest.mark.parametrize("damage", ["Missing", "Corrupt"])
@pytest.mark.parametrize("initial", [True, False], ids=["first_load", "next_load"])
@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_a_lost_source_file_fails_the_load_when_the_session_skips_such_files(
    rig: LeaseLoadRig, load_type: str, initial: bool, damage: str
) -> None:
    """The rows of the lost file must not silently be left out of the target."""
    rig.create_source(ROWS)
    old = set(_files(rig, rig.source))
    if not initial:
        rig.load(load_type, "run-1")
    rig.insert([(4, "d")])
    # The file of the newest rows: every load type has to read it.
    for file in set(_files(rig, rig.source)) - old:
        if damage == "Missing":
            file.unlink()
        else:
            file.write_bytes(b"not parquet" * (file.stat().st_size // 11 + 1))
            file.with_name(f".{file.name}.crc").unlink(missing_ok=True)
    setting = f"spark.sql.files.ignore{damage}Files"
    rig.spark.conf.set(setting, "true")
    try:
        with pytest.raises(Exception):  # noqa: B017 - Spark's own file error, or its mapping
            rig.load(load_type, "run-2")
        assert rig.spark.conf.get(setting) == "true"
    finally:
        rig.spark.conf.unset(setting)

    if initial:
        assert not rig.spark.catalog.tableExists(rig.target)
    else:
        assert rig.rows(rig.target, "id", "name") == ROWS
