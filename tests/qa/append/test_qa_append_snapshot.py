"""APPEND_LOAD snapshot comparison: a RESTORE commit in the source range L+1..V.

Contract: docs/load-types.md "When the change feed cannot be trusted": "APPEND_LOAD: rows
present at V and not at L (EXCEPT ALL on the business columns) are appended. The load
logs at WARNING that it used a snapshot comparison, and why. If either snapshot is no
longer readable, the load fails with CHANGE_FEED_UNAVAILABLE." And the load-type table:
APPEND_LOAD target holds "Every row ever added to the source"; "Updates and deletes in
the source are ignored by design."
Oracle: EXCEPT ALL in plain Python over time-travel snapshots (Counter subtraction).
"""

from __future__ import annotations

import pytest
from hf_qa_append_oracle import (  # noqa: F401 - fast_file_listing is an autouse fixture
    METADATA,
    SV,
    error_code,
    except_all,
    fast_file_listing,
    history,
    inserted_by_commit,
    latest,
    metadata_problems,
    operations_after,
    properties,
    snapshot_rows,
    staging_identifier,
    warnings_of,
    with_version,
)
from hf_qa_helpers import World, assert_same_rows, table_rows

from handuflow.data_flow_manager.dataclass.enforce_schema import EnforceSchema
from handuflow.data_flow_manager.dataclass.schema_field import SchemaField
from handuflow.data_flow_manager.load_strategy import AppendLoadStrategy
from handuflow.platform.exceptions import DataFlowError

SCHEMA = "id INT, name STRING"
BUSINESS = ["id", "name"]
VACUUM = ["VACUUM START", "VACUUM END"]


def _snapshot_expected(world: World, base: int, version: int, columns=BUSINESS) -> list[dict]:
    """Rows the snapshot comparison must leave in the target (documented rule)."""

    spark = world.spark
    at_base = snapshot_rows(spark, world.src(), base, columns)
    at_v = snapshot_rows(spark, world.src(), version, columns)
    return with_version(at_base, base) + with_version(except_all(at_v, at_base, columns), version)


def test_restore_in_the_range_appends_except_all_of_the_two_snapshots(world: World, caplog) -> None:
    """Documented snapshot comparison: EXCEPT ALL (multiset), rows tagged with V.

    docs/load-types.md, "When the change feed cannot be trusted" (quoted in the module
    docstring); load_mode SNAPSHOT_COMPARISON and records_read = "both snapshots"
    ("Reference / LoadResult"). The scenario tells EXCEPT ALL apart from EXCEPT DISTINCT
    (a second copy of an existing row, NULLs included) and from the change feed (a
    rolled-back insert).
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a"), (2, "b"), (9, None)])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    world.insert(SCHEMA, [(2, "b"), (9, None)])
    world.insert(SCHEMA, [(3, "c")])
    keep = latest(spark, world.src())
    world.insert(SCHEMA, [(4, "d")])
    world.sql(f"RESTORE TABLE {world.src()} TO VERSION AS OF {keep}")
    version = latest(spark, world.src())
    target_before = latest(spark, world.tgt())

    result = world.load("APPEND_LOAD", run_id="run-1")

    expected = _snapshot_expected(world, base, version)
    assert sorted((r["id"], r[SV]) for r in expected if r[SV] == version) == [
        (2, version),
        (3, version),
        (9, version),
    ]
    actual = table_rows(spark, world.tgt())
    assert_same_rows(expected, actual, [*BUSINESS, SV], label="snapshot comparison")
    new_rows = [r for r in actual if r["__x_run_id"] == "run-1"]
    assert len(new_rows) == 3
    assert metadata_problems(new_rows, BUSINESS, run_id="run-1") == []
    assert result.load_mode == "SNAPSHOT_COMPARISON"
    assert result.records_read == 6 + 3
    assert (result.records_inserted, result.records_written) == (3, 3)
    assert operations_after(spark, world.tgt(), target_before) == [
        "WRITE",
        "SET TBLPROPERTIES",
        *VACUUM,
    ]
    assert properties(spark, world.tgt())["handuflow.sourceVersion"] == str(version)
    messages = [m for m in warnings_of(caplog, world) if "comparing the source snapshots" in m]
    assert len(messages) == 1 and str([version]) in messages[0], warnings_of(caplog, world)


def test_restore_in_the_range_keeps_every_row_ever_added(world: World, caplog) -> None:
    """QA-DEFECT C42: with any RESTORE in L+1..V, rows inserted and later removed are never
    appended, an UPDATE is appended as a new row, and no not-append-only WARNING is logged.

    docs/load-types.md: APPEND_LOAD target holds "Every row ever added to the source";
    "Incremental load: the change feed rows with _change_type = insert ... Updates and
    deletes in the source are ignored by design. If the range holds update or delete
    changes, the load logs a WARNING listing those commit versions." The snapshot rule
    ("rows present at V and not at L") contradicts these when the range also holds
    inserts that were deleted, updates, or inserts rolled back by the RESTORE; the change
    data of the ordinary (non-RESTORE) commits is trustworthy and says what was added.
    Expected = initial snapshot + inserts of the non-RESTORE commits (oracle from
    snapshots per commit), with no updated value appended.
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    world.insert(SCHEMA, [(3, "c")])
    world.sql(f"DELETE FROM {world.src()} WHERE id = 3")
    v_delete = latest(spark, world.src())
    world.sql(f"UPDATE {world.src()} SET name = 'a2' WHERE id = 1")
    v_update = latest(spark, world.src())
    world.insert(SCHEMA, [(4, "d")])
    keep = latest(spark, world.src())
    world.insert(SCHEMA, [(5, "e")])
    world.sql(f"RESTORE TABLE {world.src()} TO VERSION AS OF {keep}")
    version = latest(spark, world.src())

    result = world.load("APPEND_LOAD", run_id="run-1")
    assert result.success and result.load_mode == "SNAPSHOT_COMPARISON", result

    expected = with_version(snapshot_rows(spark, world.src(), base, BUSINESS), base)
    expected += inserted_by_commit(spark, world.src(), base + 1, version, BUSINESS, restore="none")
    assert sorted(r["id"] for r in expected) == [1, 2, 3, 4, 5]
    actual = table_rows(spark, world.tgt())

    problems: list[str] = []
    expected_pairs = sorted((r["id"], r["name"]) for r in expected)
    actual_pairs = sorted((r["id"], r["name"]) for r in actual)
    if actual_pairs != expected_pairs:
        problems.append(f"target rows {actual_pairs}, expected {expected_pairs}")
    not_append_only = [m for m in warnings_of(caplog, world) if "not append-only" in m]
    if not any(str(v_delete) in m and str(v_update) in m for m in not_append_only):
        problems.append(
            f"no WARNING listing the delete/update commits {[v_delete, v_update]}: "
            f"{warnings_of(caplog, world)}"
        )
    assert not problems, problems


def test_map_column_with_restore_in_the_range_loads_by_snapshot_comparison(
    world: World,
) -> None:
    """QA-DEFECT C44: a MAP business column makes the snapshot comparison fail with a raw
    Spark AnalysisException (EXCEPT ALL is not defined on MAP), on every run.

    docs/load-types.md, "When the change feed cannot be trusted": APPEND_LOAD appends "rows
    present at V and not at L (EXCEPT ALL on the business columns)"; the only documented
    failure of the comparison is CHANGE_FEED_UNAVAILABLE ("If either snapshot is no longer
    readable"). MAP columns load through the change feed, so they must load here too.
    """

    spark = world.spark
    schema = "id INT, attrs MAP<STRING, STRING>"
    columns = ["id", "attrs"]
    world.create_source(schema, [(1, {"k": "v1"})])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    world.insert(schema, [(2, {"k": "v2", "z": "x"})])
    keep = latest(spark, world.src())
    world.insert(schema, [(3, {"k": "v3"})])
    world.sql(f"RESTORE TABLE {world.src()} TO VERSION AS OF {keep}")
    version = latest(spark, world.src())
    target_before = history(spark, world.tgt())

    failure = None
    try:
        result = world.load("APPEND_LOAD", run_id="run-1")
    except Exception as error:  # noqa: BLE001 - the outcome is asserted below
        result, failure = None, error
    if failure is not None:
        assert history(spark, world.tgt()) == target_before, "a failed load wrote the target"
    assert failure is None, f"{type(failure).__name__}: {str(failure)[:400]}"
    assert result.load_mode == "SNAPSHOT_COMPARISON"
    assert_same_rows(
        _snapshot_expected(world, base, version, columns),
        table_rows(spark, world.tgt()),
        [*columns, SV],
        label="map snapshot comparison",
    )


def test_enforce_schema_field_added_after_l_with_restore_in_the_range(world: World) -> None:
    """QA-DEFECT C43: a field added to feed_specs.enforce_schema (and to the source) after L
    makes the snapshot comparison fail with ENFORCE_SCHEMA_MISMATCH while reading the
    snapshot at L, which predates the column.

    docs/load-types.md, "Schema changes in the source": "An added column is added to the
    target. Rows loaded before it have NULL there." "feed_specs.enforce_schema ... works
    the same way for every load type." The change-feed path loads this case (see
    test_qa_append_schema.py::test_enforce_schema_field_added_after_l_on_the_change_feed_path);
    the snapshot comparison (EXCEPT ALL of V and L, the column NULL at L) must as well.
    """

    spark = world.spark
    fields = [SchemaField("id", "integer"), SchemaField("name", "string")]
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    world.load("APPEND_LOAD", run_id="run-0", enforce_schema=EnforceSchema("struct", fields))
    base = latest(spark, world.src())
    world.sql(f"ALTER TABLE {world.src()} ADD COLUMNS (extra STRING)")
    wide = "id INT, name STRING, extra STRING"
    world.insert(wide, [(3, "c", "x3")])
    keep = latest(spark, world.src())
    world.insert(wide, [(4, "d", "x4")])
    world.sql(f"RESTORE TABLE {world.src()} TO VERSION AS OF {keep}")
    version = latest(spark, world.src())
    wider = EnforceSchema("struct", [*fields, SchemaField("extra", "string")])
    target_before = history(spark, world.tgt())

    failure = None
    try:
        result = world.load("APPEND_LOAD", run_id="run-1", enforce_schema=wider)
    except DataFlowError as error:
        result, failure = None, error
    if failure is not None:
        assert history(spark, world.tgt()) == target_before, "a failed load wrote the target"
    assert failure is None, f"{error_code(failure)}: {failure}"
    assert result.load_mode == "SNAPSHOT_COMPARISON"
    columns = ["id", "name", "extra"]
    assert_same_rows(
        _snapshot_expected(world, base, version, columns),
        table_rows(spark, world.tgt()),
        [*columns, SV],
        label="enforce_schema snapshot comparison",
    )


def test_crash_after_a_snapshot_comparison_append_then_rerun(world: World, monkeypatch) -> None:
    """A stopped snapshot-comparison load is re-run without duplicates, then moves on.

    docs/load-types.md, "Re-runs" and "APPEND_LOAD re-runs when the source moved on": rows
    with __x_source_version > L (here all tagged V) show the range was appended; with
    M = V nothing is appended, and after more commits only the later inserts are.
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a")])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    world.insert(SCHEMA, [(2, "b")])
    keep = latest(spark, world.src())
    world.insert(SCHEMA, [(3, "c")])
    world.sql(f"RESTORE TABLE {world.src()} TO VERSION AS OF {keep}")
    version = latest(spark, world.src())

    def crash(*_args, **_kwargs):
        raise RuntimeError("QA: stopped before recording progress")

    monkeypatch.setattr(AppendLoadStrategy, "_record_progress", crash)
    with pytest.raises(RuntimeError, match="QA: stopped"):
        world.load("APPEND_LOAD", run_id="run-crash")
    monkeypatch.undo()
    expected = _snapshot_expected(world, base, version)
    assert_same_rows(expected, table_rows(spark, world.tgt()), [*BUSINESS, SV], label="crash")

    rerun = world.load("APPEND_LOAD", run_id="run-rerun")
    assert rerun.success and (rerun.records_inserted, rerun.records_written) == (0, 0)
    assert_same_rows(expected, table_rows(spark, world.tgt()), [*BUSINESS, SV], label="re-run")
    assert properties(spark, world.tgt())["handuflow.sourceVersion"] == str(version)

    world.insert(SCHEMA, [(6, "f")])
    final = latest(spark, world.src())
    later = world.load("APPEND_LOAD", run_id="run-later")
    assert later.load_mode == "INCREMENTAL" and later.records_inserted == 1
    expected += inserted_by_commit(spark, world.src(), version + 1, final, BUSINESS)
    assert_same_rows(expected, table_rows(spark, world.tgt()), [*BUSINESS, SV], label="later")


def test_unreadable_snapshot_at_l_is_change_feed_unavailable_before_any_write(
    world: World,
) -> None:
    """Snapshot comparison whose snapshot at L was vacuumed: HF-LOAD-012, nothing written.

    docs/load-types.md, "When the change feed cannot be trusted": "If either snapshot is
    no longer readable, the load fails with CHANGE_FEED_UNAVAILABLE." "Preconditions":
    "Any failure stops the load before anything is written."
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a")])
    world.insert(SCHEMA, [(2, "b")])
    world.load("APPEND_LOAD", run_id="run-0")
    world.sql(f"OPTIMIZE {world.src()}")
    world.insert(SCHEMA, [(3, "c")])
    keep = latest(spark, world.src())
    world.insert(SCHEMA, [(4, "d")])
    world.sql(f"RESTORE TABLE {world.src()} TO VERSION AS OF {keep}")
    key = "spark.databricks.delta.retentionDurationCheck.enabled"
    spark.conf.set(key, "false")
    try:
        world.sql(f"VACUUM {world.src()} RETAIN 0 HOURS")
    finally:
        spark.conf.unset(key)
    target_history = history(spark, world.tgt())
    staging_history = history(spark, staging_identifier(world))
    rows = table_rows(spark, world.tgt())

    with pytest.raises(DataFlowError) as excinfo:
        world.load("APPEND_LOAD", run_id="run-1")

    assert error_code(excinfo.value) == "HF-LOAD-012"
    assert history(spark, world.tgt()) == target_history
    assert history(spark, staging_identifier(world)) == staging_history
    assert_same_rows(rows, table_rows(spark, world.tgt()), [*BUSINESS, *METADATA])
