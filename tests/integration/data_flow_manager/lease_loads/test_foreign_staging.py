"""A first load never loads the staging rows of another run (QA review finding, 2026-12-24).

The staging table has one name per target, and a target that does not exist yet has no
lease. Two overlapping first runs can therefore both write staging. A FULL_LOAD then
created the target from the other run's rows but recorded its own source version, so the
target stayed stale while later runs reported UNCHANGED.

The other run is played by replacing the staging table right after this load wrote it:
with rows of an older source version, or with no rows at all. The oracle is the source.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest
from hf_lease_load_helpers import LOAD_TYPES, LeaseLoadRig
from pyspark.sql import functions as F

from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.data_flow_manager.load_strategy.base import LoadStrategy
from handuflow.platform.exceptions import DataFlowError, LoadErrors

ROWS = [(1, "a"), (2, "b"), (3, "c")]


def _replace_staging(
    rig: LeaseLoadRig, monkeypatch: pytest.MonkeyPatch, *, empty: bool, times: int
) -> list[int]:
    """After this load's staging write, another run rewrites staging, ``times`` times."""

    original = LoadStrategy._target_prep
    seen: list[int] = []

    def target_prep(self: LoadStrategy) -> Any:
        if len(seen) < times:
            seen.append(1)
            staging = self.staging_identifier
            rows = rig.spark.table(staging).where("false" if empty else "id = 1").collect()
            foreign = rig.spark.createDataFrame(rows, rig.spark.table(staging).schema)
            foreign = foreign.withColumn("__x_run_id", F.lit("another-run"))
            rig.spark.sql(f"DROP TABLE {staging}")
            foreign.write.format("delta").saveAsTable(staging)
        return original(self)

    monkeypatch.setattr(LoadStrategy, "_target_prep", target_prep)
    return seen


@pytest.mark.parametrize("leased", [True, False], ids=["lease", "no_lease"])
@pytest.mark.parametrize("empty", [False, True], ids=["other_rows", "no_rows"])
@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_a_first_load_never_creates_the_target_from_another_runs_staging(
    rig: LeaseLoadRig,
    monkeypatch: pytest.MonkeyPatch,
    load_type: str,
    empty: bool,
    leased: bool,
) -> None:
    rig.create_source(ROWS)
    seen = _replace_staging(rig, monkeypatch, empty=empty, times=1)

    result = (rig.leased_load if leased else rig.load)(load_type, "run-1")

    assert seen == [1]
    assert result.success
    assert rig.rows(rig.target, "id", "name") == ROWS
    assert rig.rows(rig.target, "__x_run_id") == [("run-1",)] * len(ROWS)
    version = rig.properties(rig.target)["handuflow.sourceVersion"]
    assert version == str(rig.latest_version(rig.source))


@pytest.mark.parametrize("leased", [True, False], ids=["lease", "no_lease"])
def test_a_full_load_whose_staging_is_replaced_every_time_fails_and_writes_nothing(
    rig: LeaseLoadRig, monkeypatch: pytest.MonkeyPatch, leased: bool
) -> None:
    rig.create_source(ROWS)
    _replace_staging(rig, monkeypatch, empty=False, times=100)

    with pytest.raises(DataFlowError) as caught:
        (rig.leased_load if leased else rig.load)("FULL_LOAD", "run-1")

    assert caught.value.code == LoadErrors.CONCURRENT_LOAD.code
    assert not rig.spark.catalog.tableExists(rig.target)


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_without_a_lease_a_lost_create_race_is_planned_again(
    rig: LeaseLoadRig, monkeypatch: pytest.MonkeyPatch, load_type: str
) -> None:
    """The other run creates the whole target first: no raw TABLE_ALREADY_EXISTS error."""
    rig.create_source(ROWS)
    original = LoadStrategy._target_prep
    calls: list[int] = []

    def target_prep(self: LoadStrategy) -> Any:
        prepared = original(self)
        calls.append(1)
        if len(calls) == 1:
            other = rig.context("run-2")
            # A project with its own staging prefix, so only the target is shared.
            other.staging_layer = replace(other.staging_layer, table_prefix="other_")
            STRATEGIES[load_type](rig.manifest(load_type), other).execute()
        return prepared

    monkeypatch.setattr(LoadStrategy, "_target_prep", target_prep)

    result = rig.load(load_type, "run-1")

    assert result.success
    assert rig.rows(rig.target, "id", "name") == ROWS
    assert rig.rows(rig.target, "__x_run_id") == [("run-2",)] * len(ROWS)
