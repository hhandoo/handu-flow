"""C05: a target ``format`` of ``Delta`` / ``DELTA`` passes validation, then step 8 fails.

docs/load-types.md, "Preconditions": "Source and target format are delta | APPEND_LOAD,
INCREMENTAL_CDC, SCD_TYPE_2 | validation | validation error". Validation compares the
format case-insensitively, so ``Delta`` is accepted (asserted through the Orchestrator
below); a feed that passes validation must then load. README "Errors and logging": "All
handu-flow errors are HanduflowError subclasses with a stable code".

The defect: step 8 (``_enforce_partitioning`` for the change-feed types, ``_optimize_table``
when optimize is enabled) compares the format case-sensitively and raises a bare
ValueError after steps 6 and 7 committed.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_qa_failure_faults import (
    BASE_ROWS,
    BUSINESS,
    FAILED_RUN,
    INITIAL_RUN,
    RETRY_RUN,
    SCHEMA,
    Rig,
    chain_text,
    data_ops,
    manifest_with_target_format,
    outcome,
    run_manifest,
)
from hf_qa_helpers import (
    Project,
    World,
    assert_same_rows,
    feed_yaml,
    latest_version,
    snapshot,
    table_property,
    table_rows,
)

from handuflow import HanduflowError
from handuflow.data_flow_manager.dataclass.optimize_command import OptimizeCommand
from handuflow.orchestrator.run_result import RunResult, RunStage


@pytest.mark.parametrize("load_type", ["APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_change_feed_load_into_target_format_Delta_succeeds(world: World, load_type: str) -> None:
    """Regression for QA defect C05 (fixed): an initial load into ``format: Delta`` succeeds.

    Expected: a successful INITIAL LoadResult (the format passed validation, and the load
    reads and writes Delta tables either way). Actual: ValueError("Partitioning is only
    supported for Delta tables. Got format=Delta.") from step 8, after the creating commit.
    """

    world.create_source(SCHEMA, BASE_ROWS)
    manifest = manifest_with_target_format(world, load_type, "Delta")
    result = outcome(lambda: run_manifest(world, manifest, INITIAL_RUN))
    assert not isinstance(result, Exception), f"load failed: {chain_text(result)}"
    assert result.success and result.load_mode == "INITIAL", result


def test_full_load_into_target_format_DELTA_with_optimize_succeeds(world: World) -> None:
    """Regression for QA defect C05 (fixed): FULL_LOAD into ``format: DELTA`` with optimize.

    docs CONFIGURATION.md: optimize_command "Runs OPTIMIZE after the load". Actual: the
    overwrite and the ALTER commit, then ``_optimize_table`` raises a bare ValueError.
    """

    world.create_source(SCHEMA, BASE_ROWS)
    manifest = manifest_with_target_format(
        world, "FULL_LOAD", "DELTA", optimize_command=OptimizeCommand(enabled=True)
    )
    result = outcome(lambda: run_manifest(world, manifest, INITIAL_RUN))
    assert not isinstance(result, Exception), f"load failed: {chain_text(result)}"
    assert result.success, result


def test_target_format_Delta_loads_commit_consistent_data(world: World) -> None:
    """Regression for QA defect C05 (fixed): what loads into ``format: Delta`` commit.

    This test used to pin the defective behaviour (every run raised a bare ValueError
    from step 8 after its data commit). That oracle contradicted the documented
    contract quoted in the module docstring (a feed that passes validation loads; every
    error is a HanduflowError), so it now checks the same commits against the contract:
    each run succeeds, the target equals the oracle at each V with sourceVersion = V,
    no partitioning rewrite happens, and a run with an unchanged source returns
    UNCHANGED without writing to the target.
    """

    world.create_source(SCHEMA, BASE_ROWS)
    rig = Rig(world, "INCREMENTAL_CDC")
    rig.initial_version = latest_version(world.spark, world.src())
    rig.initial_rows = snapshot(world.spark, world.src(), rig.initial_version)
    manifest = manifest_with_target_format(world, "INCREMENTAL_CDC", "Delta")

    first = run_manifest(world, manifest, INITIAL_RUN)
    assert first.success and first.load_mode == "INITIAL", first
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(
        rig.initial_version
    )
    assert_same_rows(rig.initial_rows, table_rows(world.spark, world.tgt()), BUSINESS)

    version = rig.change()
    second = run_manifest(world, manifest, FAILED_RUN)
    assert second.success, second
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(version)
    rig.assert_target_matches(version, "after the second run")
    ops = data_ops([op for _, op in rig.state().ops])
    assert ops == ["CREATE TABLE AS SELECT", "MERGE"], ops

    third = run_manifest(world, manifest, RETRY_RUN)
    assert third.success and third.load_mode == "UNCHANGED", third
    assert data_ops([op for _, op in rig.state().ops]) == ops, "UNCHANGED wrote to the target"


def test_orchestrator_runs_a_validated_feed_with_target_format_Delta(
    world: World, tmp_path: Path
) -> None:
    """Regression for QA defect C05 (fixed), public API: a feed that passes validation loads.

    docs API_REFERENCE.md: "Validation and data quality failures are returned as
    RunResult(success=False, ...)". The feed (INCREMENTAL_CDC, target format ``Delta``)
    passes validation; expected RunResult(success=True, stage=COMPLETED). Actual:
    Orchestrator.run raises DataFlowError HF-DISPATCH-002 whose cause is the ValueError,
    after the target was created; POST_LOAD checks never run.
    """

    world.create_source(SCHEMA, BASE_ROWS)
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    feed = feed_yaml(
        "cdc_feed", "INCREMENTAL_CDC", (world.source_db, "src"), (world.target_db, "tgt")
    )
    feed["target"]["format"] = "Delta"
    project.add_feed("cdc_feed.yml", feed)
    result = outcome(lambda: project.run(world.spark))
    assert not (isinstance(result, RunResult) and result.stage == RunStage.VALIDATION), result
    assert isinstance(result, RunResult), (
        f"Orchestrator.run raised {type(result).__name__} "
        f"{getattr(result, 'code', '')}: {chain_text(result)}"
    )
    assert result.success and result.stage == RunStage.COMPLETED, result
    assert not isinstance(result, HanduflowError)
