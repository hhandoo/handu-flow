"""Lost source history: removed commit files, a partly vacuumed or unloggable snapshot.

Preconditions (docs/load-types.md, "Preconditions", checked "at load"; "Any failure
stops the load before anything is written"):
  - "Change data exists for every version L+1 ... V ... | CHANGE_FEED_UNAVAILABLE"
"When the change feed cannot be trusted": "If either snapshot is no longer readable, the
  load fails with CHANGE_FEED_UNAVAILABLE." ERROR_CODES.md HF-LOAD-012: "... (vacuumed,
  recorded before the change feed was enabled, or no longer readable). To recover, drop
  the target table so the next run does an initial load."
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from hf_qa_failure_checks import assert_refused, recover_by_dropping_the_target
from hf_qa_failure_delta import (
    append_one_file,
    checkpoint,
    create_source_table,
    data_files_of,
    delete_commit_files,
)
from hf_qa_failure_faults import (
    BUSINESS,
    FAILED_RUN,
    LOAD_TYPES,
    RETRY_RUN,
    SCHEMA,
    Rig,
    chain_text,
    outcome,
)
from hf_qa_helpers import World, assert_same_rows, latest_version, snapshot

from handuflow.platform.exceptions import DataFlowError, LoadErrors


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_change_feed_range_missing_from_the_source_history(
    make_rig: Callable[..., Rig], load_type: str
) -> None:
    """Every source commit file before V is gone (log cleanup after a checkpoint at V).

    The change data of L+1 ... V can no longer be read and DESCRIBE HISTORY no longer
    lists those versions. Expected: the change-feed types fail with
    CHANGE_FEED_UNAVAILABLE (HF-LOAD-012) naming the missing versions, before anything is written; the documented recovery (drop the
    target) loads the snapshot at V. FULL_LOAD only needs the snapshot at V: it reloads.
    """

    rig = make_rig(load_type)
    rig.setup()
    version = rig.change()  # two commits: L+1 and L+2 = V
    checkpoint(rig.spark, rig.src)
    removed = delete_commit_files(rig.spark, rig.src, range(0, version))
    assert removed, "precondition: commit files were removed"
    if load_type == "FULL_LOAD":
        result = rig.load(RETRY_RUN)
        assert result.success and result.load_mode == "RELOAD", result
        assert_same_rows(snapshot(rig.spark, rig.src, version), rig.state().rows, BUSINESS)
        return
    error = assert_refused(rig, LoadErrors.CHANGE_FEED_UNAVAILABLE.code)
    assert error.context.get("missing_versions"), error.context
    recover_by_dropping_the_target(rig, version)


def _snapshot_comparison_source(world: World) -> tuple[int, list[int]]:
    """A source whose next load must use snapshot comparison (a RESTORE in L+1 ... V).

    Versions: 1 = 40 large rows (one file), 2 = ids 101-102 (one file), 3 = id 103 (the
    smallest file); the initial load pins L = 3. The caller then deletes id 103 (its whole
    file leaves the table), inserts id 104 and restores the version after the delete.
    Spark packs the snapshot's files by size, largest first, so the smallest file (only
    in the snapshot at L) is not in the first input partition that a ``limit(1)`` probe
    reads. Returns (L, ids of the file that only the snapshot at L still uses).
    """

    src = world.src()
    create_source_table(world.spark, src, SCHEMA)
    append_one_file(
        world.spark, src, SCHEMA, [(i, f"large-row-{i:04d}-" + "x" * 60, i) for i in range(1, 41)]
    )
    append_one_file(world.spark, src, SCHEMA, [(101, "s", 1), (102, "s", 2)])
    append_one_file(world.spark, src, SCHEMA, [(103, "s", 3)])
    return latest_version(world.spark, src), [103]


def test_partly_vacuumed_old_snapshot_fails_with_change_feed_unavailable(world: World) -> None:
    """Regression for QA defect C46 (fixed): a snapshot at L missing one data file is reported as unreadable.

    docs "When the change feed cannot be trusted": "If either snapshot is no longer
    readable, the load fails with CHANGE_FEED_UNAVAILABLE" (whose message tells the
    operator how to recover). Here a data file of the snapshot at L that the snapshot at V
    no longer uses was removed (as VACUUM does). The readability probe reads one row (one
    file), passes, and the comparison then fails with a raw Spark file-not-found error.
    """

    src = world.src()
    last, small_ids = _snapshot_comparison_source(world)
    rig = Rig(world, "INCREMENTAL_CDC")
    rig.initial_version = last
    rig.initial_rows = snapshot(world.spark, src, last)
    assert rig.load(FAILED_RUN).success
    small_files = data_files_of(world.spark, src, last, small_ids)
    world.sql(f"DELETE FROM {src} WHERE id = 103")
    after_delete = latest_version(world.spark, src)
    append_one_file(world.spark, src, SCHEMA, [(104, "s", 4)])
    world.sql(f"RESTORE TABLE {src} TO VERSION AS OF {after_delete}")
    version = latest_version(world.spark, src)
    assert len(small_files) == 1
    for path in small_files:
        path.unlink()
    # The probe handu-flow ran before the fix (one row of the snapshot at L) still succeeds.
    # Delta's limit pushdown (part of stats-based data skipping) would pick the one file
    # it reads in the snapshot state's order, which varies between runs, so the probe is
    # made with it off: Spark then reads the largest file first (see the helper above).
    skipping = "spark.databricks.delta.stats.skipping"
    previous = world.spark.conf.get(skipping, None)
    world.spark.conf.set(skipping, "false")
    try:
        assert (
            world.spark.read.format("delta")
            .option("versionAsOf", last)
            .table(src)
            .limit(1)
            .collect()
        )
    finally:
        if previous is None:
            world.spark.conf.unset(skipping)
        else:
            world.spark.conf.set(skipping, previous)
    before = rig.state()

    error = outcome(lambda: rig.load(RETRY_RUN))
    assert isinstance(error, Exception), f"expected a failure, got {error}"
    assert rig.state().ops == before.ops, "the failed load committed to the target"
    assert (
        isinstance(error, DataFlowError) and error.code == LoadErrors.CHANGE_FEED_UNAVAILABLE.code
    ), (
        f"expected HF-LOAD-012 CHANGE_FEED_UNAVAILABLE, got {type(error).__name__}: "
        f"{chain_text(error)[:300]}"
    )
    assert version > after_delete


def test_old_snapshot_without_its_commit_log_fails_with_change_feed_unavailable(
    world: World,
) -> None:
    """Regression for QA defect C46 (fixed): a snapshot at L whose log was cleaned up is CHANGE_FEED_UNAVAILABLE.

    docs: "If either snapshot is no longer readable, the load fails with
    CHANGE_FEED_UNAVAILABLE" (HF-LOAD-012, "... or no longer readable. To recover, drop
    the target table"). Here the commits up to L were removed by log cleanup after a
    checkpoint at V, while L+1 ... V are still in the history, so the RESTORE in the range
    is seen and the snapshot at L cannot be time-travelled to. Actual: SOURCE_UNREADABLE
    (HF-LOAD-009), whose message gives no recovery.
    """

    src = world.src()
    create_source_table(world.spark, src, SCHEMA)
    append_one_file(world.spark, src, SCHEMA, [(1, "a", 1), (2, "b", 2)])
    append_one_file(world.spark, src, SCHEMA, [(3, "c", 3)])
    last = latest_version(world.spark, src)
    rig = Rig(world, "INCREMENTAL_CDC")
    assert rig.load(FAILED_RUN).success
    world.sql(f"UPDATE {src} SET name = 'z' WHERE id = 1")
    world.sql(f"RESTORE TABLE {src} TO VERSION AS OF {last}")
    checkpoint(world.spark, src)
    delete_commit_files(world.spark, src, range(0, last + 1))
    before = rig.state()

    error = outcome(lambda: rig.load(RETRY_RUN))
    assert isinstance(error, Exception), f"expected a failure, got {error}"
    assert rig.state().ops == before.ops, "the failed load committed to the target"
    assert (
        isinstance(error, DataFlowError) and error.code == LoadErrors.CHANGE_FEED_UNAVAILABLE.code
    ), (
        f"expected HF-LOAD-012 CHANGE_FEED_UNAVAILABLE, got {getattr(error, 'code', '')} "
        f"{type(error).__name__}: {chain_text(error)[:300]}"
    )
