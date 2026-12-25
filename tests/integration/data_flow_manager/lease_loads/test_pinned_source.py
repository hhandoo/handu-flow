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


@pytest.mark.parametrize("through_view", [False, True])
@pytest.mark.parametrize("has_pre_load", [False, True])
def test_custom_selection_reads_the_pinned_source_or_is_guarded(
    rig: LeaseLoadRig, tmp_path: Path, has_pre_load: bool, through_view: bool
) -> None:
    """The source moves past the pin. A selection that names the source reads it at the
    pin (docs/load-types.md "FULL_LOAD"). Read through a view it cannot be pinned: with
    PRE_LOAD checks the load is refused (design 7.5), without them it reads the latest."""

    rig.create_source([(1, "a"), (2, "b")])
    name = rig.source
    if through_view:
        name = f"{rig.source}_view"
        rig.spark.sql(f"CREATE VIEW {name} AS SELECT * FROM {rig.source}")
    sql_file = tmp_path / "selection.sql"
    sql_file.write_text(f"SELECT id, name FROM {name}", "utf-8")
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

    if through_view and has_pre_load:
        with pytest.raises(DataFlowError) as caught:
            STRATEGIES["FULL_LOAD"](manifest, context).execute()
        assert caught.value.code == LoadErrors.SOURCE_CHANGED_SINCE_CHECKS.code
        assert not rig.spark.catalog.tableExists(rig.target)
        return
    STRATEGIES["FULL_LOAD"](manifest, context).execute()
    pinned = [(1, "a"), (2, "b")]
    assert rig.rows(rig.target, "id", "name") == pinned + ([(3, "c")] if through_view else [])


def test_a_commit_that_changes_no_row_does_not_stop_a_checked_load(
    rig: LeaseLoadRig, tmp_path: Path
) -> None:
    """The source, read through a view, is compacted after the pin: the checked rows are
    still the rows loaded, so the guard lets the load pass."""

    rig.create_source([(1, "a")])
    rig.insert([(2, "b")])
    rig.spark.sql(f"CREATE VIEW {rig.source}_v AS SELECT * FROM {rig.source}")
    sql_file = tmp_path / "selection.sql"
    sql_file.write_text(f"SELECT id, name FROM {rig.source}_v", "utf-8")
    manifest = replace(
        rig.manifest("FULL_LOAD"),
        feed_specs=FeedSpecs(
            primary_key="id",
            custom_selection=CustomSelection(enabled=True, sql_file=str(sql_file)),
        ),
    )
    snapshot = resolve_snapshot(
        rig.spark, [manifest], run_id="run-1", logger=rig.logger, pre_load_feeds=["feed"]
    )
    history = f"DESCRIBE HISTORY {rig.source}"
    before = rig.spark.sql(history).count()
    rig.spark.sql(f"OPTIMIZE {rig.source}")
    assert rig.spark.sql(history).count() == before + 1
    STRATEGIES["FULL_LOAD"](manifest, rig.context("run-1", run_snapshot=snapshot)).execute()
    assert rig.rows(rig.target, "id", "name") == [(1, "a"), (2, "b")]
