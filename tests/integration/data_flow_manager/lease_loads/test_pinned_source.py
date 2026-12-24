"""The load strategies read the run snapshot's pinned source version (C18)."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest
from hf_lease_load_helpers import LOAD_TYPES, LeaseLoadRig

from handuflow.data_flow_manager.dataclass.custom_selection import CustomSelection
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.data_flow_manager.run_snapshot import resolve_snapshot
from handuflow.platform.exceptions import DataFlowError, LoadErrors


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_the_load_reads_the_pinned_version(rig: LeaseLoadRig, load_type: str) -> None:
    rig.create_source([(1, "a"), (2, "b")])
    snapshot = rig.snapshot(load_type, "run-1")
    pinned = rig.latest_version(rig.source)
    # A commit after the pin (during PRE_LOAD) is not loaded by this run.
    rig.insert([(3, "c")])

    result = rig.load(load_type, "run-1", run_snapshot=snapshot)

    assert result.source_version == pinned
    assert rig.rows(rig.target, "id", "name") == [(1, "a"), (2, "b")]
    assert rig.properties(rig.target)["handuflow.sourceVersion"] == str(pinned)


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "INCREMENTAL_CDC"])
def test_a_source_replaced_after_the_pin_is_refused(rig: LeaseLoadRig, load_type: str) -> None:
    rig.create_source([(1, "a"), (2, "b")])
    snapshot = rig.snapshot(load_type, "run-1")
    rig.spark.sql(f"DROP TABLE {rig.source}")
    rig.create_source([(9, "z")])

    with pytest.raises(DataFlowError) as caught:
        rig.load(load_type, "run-1", run_snapshot=snapshot)

    assert caught.value.code == LoadErrors.SOURCE_CHANGED_SINCE_CHECKS.code
    assert not rig.spark.catalog.tableExists(rig.target)


@pytest.mark.parametrize("has_pre_load", [False, True])
def test_custom_selection_is_guarded_only_for_feeds_with_pre_load_checks(
    rig: LeaseLoadRig, tmp_path: Path, has_pre_load: bool
) -> None:
    """Design 7.5: the custom_selection guard applies only to feeds with PRE_LOAD
    groups. Without them, a source that moved past the pin loads as it does
    without a run snapshot (the selection reads the latest data)."""

    rig.create_source([(1, "a"), (2, "b")])
    sql_file = tmp_path / "selection.sql"
    sql_file.write_text(f"SELECT id, name FROM {rig.source}", "utf-8")
    manifest = replace(
        rig.manifest("FULL_LOAD"),
        feed_specs=FeedSpecs(
            primary_key="id",
            custom_selection=CustomSelection(enabled=True, sql_file=str(sql_file)),
        ),
    )
    snapshot = resolve_snapshot(
        rig.spark,
        [manifest],
        run_id="run-1",
        logger=rig.logger,
        pre_load_feeds=["feed"] if has_pre_load else [],
    )
    assert snapshot.has_pre_load("feed") is has_pre_load
    # The source moves after the pin (during PRE_LOAD, or while the run waits).
    rig.insert([(3, "c")])
    context = rig.context("run-1", run_snapshot=snapshot)

    if has_pre_load:
        with pytest.raises(DataFlowError) as caught:
            STRATEGIES["FULL_LOAD"](manifest, context).execute()
        assert caught.value.code == LoadErrors.SOURCE_CHANGED_SINCE_CHECKS.code
        assert not rig.spark.catalog.tableExists(rig.target)
    else:
        STRATEGIES["FULL_LOAD"](manifest, context).execute()
        assert rig.rows(rig.target, "id", "name") == [(1, "a"), (2, "b"), (3, "c")]
