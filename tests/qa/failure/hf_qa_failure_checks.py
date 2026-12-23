"""Shared assertions of the failure QA area: what a failed attempt left, and the retry."""

from __future__ import annotations

from typing import Any

from hf_qa_failure_faults import (
    BUSINESS,
    FAILED_RUN,
    INITIAL_RUN,
    KEYED,
    MAINTENANCE_OPS,
    PROGRESS_OPS,
    RETRY_RUN,
    Rig,
    TargetState,
    chain_text,
    counts,
    data_ops,
    ops_after,
    outcome,
)
from hf_qa_helpers import assert_same_rows, latest_version, snapshot, table_property, table_rows

from handuflow.platform.exceptions import DataFlowError

# The data commit each load type makes (DESCRIBE HISTORY operation).
DATA_OPS = {
    "FULL_LOAD": {"CREATE OR REPLACE TABLE AS SELECT", "CREATE TABLE AS SELECT"},
    "APPEND_LOAD": {"WRITE"},
    "INCREMENTAL_CDC": {"MERGE"},
    "SCD_TYPE_2": {"MERGE"},
}
INITIAL_OPS = {"CREATE TABLE AS SELECT", "CREATE OR REPLACE TABLE AS SELECT"}


def assert_untouched(rig: Rig, before: TargetState, after: TargetState, label: str) -> None:
    """Nothing was committed to the target: same versions, properties and rows."""

    assert after.ops == before.ops, f"{label}: new target commits {after.ops[len(before.ops) :]}"
    assert after.version == before.version, label
    assert after.source_version == before.source_version == str(rig.initial_version), label
    assert after.load_type == before.load_type == rig.load_type, label
    columns = sorted(before.rows[0])
    assert_same_rows(before.rows, after.rows, columns, label=f"{label} (target rows)")


def assert_staging_change_set(
    rig: Rig, rows: list[dict[str, Any]], version: int, run_id: str, label: str
) -> None:
    """The staging table holds the change set of a load reaching ``version`` (step 5)."""

    assert rows, f"{label}: the staging table is empty"
    assert {r["__x_run_id"] for r in rows} == {run_id}, f"{label}: staging run ids"
    if rig.load_type == "FULL_LOAD":
        assert_same_rows(snapshot(rig.spark, rig.src, version), rows, BUSINESS, label=label)
        return
    if version == rig.initial_version:  # the initial load stages the whole snapshot
        upserts, deletes = {r["id"] for r in rig.initial_rows}, set()
    else:
        upserts, deletes = rig.expected_change_keys(version)
    if rig.load_type == "APPEND_LOAD":
        expected = [r for r in snapshot(rig.spark, rig.src, version) if r["id"] in upserts]
        assert_same_rows(expected, rows, BUSINESS, label=label)
        return
    staged = {(r["id"], r["__x_change"]) for r in rows}
    assert len(staged) == len(rows), f"{label}: a key is staged twice"
    expected_keys = {(k, "upsert") for k in upserts} | {(k, "delete") for k in deletes}
    assert staged == expected_keys, f"{label}: staged changes {staged} != {expected_keys}"
    after = {r["id"]: r for r in snapshot(rig.spark, rig.src, version)}
    upsert_rows = [r for r in rows if r["__x_change"] == "upsert"]
    assert_same_rows([after[k] for k in upserts], upsert_rows, BUSINESS, label=label)


def assert_retry_recovers(rig: Rig, version: int, failed: TargetState, label: str) -> None:
    """Re-run with the fault removed: one data commit, progress recorded, target == oracle."""

    result = rig.load(RETRY_RUN)
    assert result.success, result
    assert result.source_version == version, result
    expected_mode = "RELOAD" if rig.load_type == "FULL_LOAD" else "INCREMENTAL"
    assert result.load_mode == expected_mode, result
    assert counts(result) == rig.expected_counts(version), (
        f"{label}: LoadResult (read, inserted, updated, deleted, written) {counts(result)} "
        f"!= oracle {rig.expected_counts(version)}"
    )
    assert result.target_version == latest_version(rig.spark, rig.tgt), result

    new_ops = ops_after(rig.spark, rig.tgt, failed.version)
    assert len(data_ops(new_ops)) == 1, f"{label}: retry commits {new_ops}"
    assert data_ops(new_ops)[0] in DATA_OPS[rig.load_type], new_ops
    assert new_ops[0] in DATA_OPS[rig.load_type], f"{label}: data commit first: {new_ops}"
    assert new_ops.count("SET TBLPROPERTIES") == 1, f"{label}: progress commits {new_ops}"
    assert set(new_ops) <= DATA_OPS[rig.load_type] | PROGRESS_OPS | MAINTENANCE_OPS, new_ops

    assert table_property(rig.spark, rig.tgt, "handuflow.sourceVersion") == str(version)
    assert table_property(rig.spark, rig.tgt, "handuflow.loadType") == rig.load_type
    rig.assert_target_matches(version, f"{label} (after retry)")
    assert_run_ids(rig, version, label)
    staging = table_rows(rig.spark, rig.staging)
    assert_staging_change_set(rig, staging, version, RETRY_RUN, f"{label} (staging after retry)")


def assert_run_ids(rig: Rig, version: int, label: str) -> None:
    """Rows the retry wrote carry its run id; rows it did not touch keep the initial one."""

    upserts, _ = rig.expected_change_keys(version)
    for row in table_rows(rig.spark, rig.tgt):
        if rig.load_type == "FULL_LOAD":
            expected = RETRY_RUN
        elif rig.load_type == "SCD_TYPE_2" and not row["__x_is_current"]:
            expected = INITIAL_RUN
        else:
            expected = RETRY_RUN if row["id"] in upserts else INITIAL_RUN
        assert row["__x_run_id"] == expected, f"{label}: row {row['id']} run id {row}"


def assert_initial_retry_recovers(rig: Rig, label: str) -> None:
    """Initial load retried after a failed create: one creating commit with the properties."""

    result = rig.load(RETRY_RUN)
    assert result.success, result
    assert result.load_mode == "INITIAL", result
    assert result.source_version == rig.initial_version, result
    n = len(rig.initial_rows)
    assert (result.records_read, result.records_inserted, result.records_written) == (n, n, n)
    ops = [op for _, op in rig_history(rig)]
    assert ops[0] in INITIAL_OPS, ops
    assert len(data_ops(ops)) == 1, f"{label}: {ops}"
    if rig.load_type in KEYED or rig.load_type == "APPEND_LOAD":
        # docs/load-types.md, Reference: "An initial load creates the target with these
        # properties in the same commit as its data."
        assert "SET TBLPROPERTIES" not in ops, f"{label}: {ops}"
    assert table_property(rig.spark, rig.tgt, "handuflow.sourceVersion") == str(rig.initial_version)
    rows = table_rows(rig.spark, rig.tgt)
    assert_same_rows(rig.initial_rows, rows, BUSINESS, label=f"{label} (after retry)")
    assert {r["__x_run_id"] for r in rows} == {RETRY_RUN}
    assert {r["__x_source_version"] for r in rows} == {rig.initial_version}


def rig_history(rig: Rig) -> list[tuple[int, str]]:
    rows = rig.spark.sql(f"DESCRIBE HISTORY {rig.tgt}").select("version", "operation").collect()
    return sorted((int(r["version"]), str(r["operation"])) for r in rows)


def assert_refused(rig: Rig, code: str) -> DataFlowError:
    """Load once; it must fail with ``code`` before anything is written."""

    before = rig.state()
    error = outcome(lambda: rig.load(FAILED_RUN))
    assert isinstance(error, DataFlowError), f"expected {code}, got {error!r}"
    assert error.code == code, f"expected {code}, got {error.code}: {chain_text(error)}"
    after = rig.state()
    assert after.ops == before.ops, f"the refused load committed {after.ops[len(before.ops) :]}"
    assert after.staging_exists == before.staging_exists
    if before.staging_rows:
        columns = sorted(before.staging_rows[0])
        assert_same_rows(before.staging_rows, after.staging_rows, columns, label="staging")
    return error


def recover_by_dropping_the_target(rig: Rig, version: int) -> None:
    """The documented recovery: drop the target; the next run is an initial load at V."""

    rig.world.sql(f"DROP TABLE {rig.tgt}")
    result = rig.load(RETRY_RUN)
    assert result.success and result.load_mode == "INITIAL", result
    assert result.source_version == version
    rows = table_rows(rig.spark, rig.tgt)
    if rig.load_type == "SCD_TYPE_2":
        assert all(r["__x_is_current"] for r in rows)
    assert_same_rows(snapshot(rig.spark, rig.src, version), rows, BUSINESS, label="recovered")
