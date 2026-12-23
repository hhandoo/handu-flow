"""APPEND_LOAD core contract: initial load, incremental inserts, ignored updates/deletes,
overwrites, repeated runs, empty change ranges, keys and version pinning.

Contract: docs/load-types.md ("The standard load sequence", "Metadata columns",
"Loading the target from staging / APPEND_LOAD", "Keys", "Reference").
Oracle: source snapshots read with Delta time travel and plain Python multisets
(hf_qa_append_oracle); never handu-flow's own change-set code.
"""

from __future__ import annotations

import datetime as dt

from hf_qa_append_oracle import (  # noqa: F401 - fast_file_listing is an autouse fixture
    METADATA,
    METADATA_TYPES,
    SV,
    change_feed_row_count,
    column_types,
    fast_file_listing,
    history,
    inserted_by_commit,
    latest,
    log_configuration,
    metadata_problems,
    operations_after,
    properties,
    snapshot_rows,
    spark_now,
    staging_identifier,
    table_id,
    warnings_of,
    with_version,
)
from hf_qa_helpers import World, assert_same_rows, table_rows

from handuflow.data_flow_manager.load_strategy import AppendLoadStrategy

SCHEMA = "id INT, name STRING"
BUSINESS = ["id", "name"]
VACUUM = ["VACUUM START", "VACUUM END"]


def _initial(world: World, rows, run_id: str = "run-0"):
    world.create_source(SCHEMA, rows)
    result = world.load("APPEND_LOAD", run_id=run_id)
    assert result.success, result
    return result


def test_initial_load_copies_the_pinned_snapshot_with_documented_metadata(world: World) -> None:
    """Initial load = all rows of the snapshot at V, one commit with the properties.

    docs/load-types.md, APPEND_LOAD: "Initial load: all rows of the snapshot at V."
    "Metadata columns": __x_run_id, __x_row_hash (SHA-256 of the sorted business columns as
    JSON), __x_load_type, __x_ingestion_date (one load time per load), __x_source_version
    ("V for snapshot rows"). "Reference": "An initial load creates the target with these
    properties in the same commit as its data." Staging "is dropped and rewritten with
    this load's change set plus the metadata columns". LoadResult fields per "Reference".
    Duplicate business rows are kept (APPEND_LOAD "does not match on keys").
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a"), (2, "b"), (2, "b"), (3, None)])
    world.sql(f"UPDATE {world.src()} SET name = 'a1' WHERE id = 1")
    world.sql(f"DELETE FROM {world.src()} WHERE id = 3")
    world.insert(SCHEMA, [(4, "d")])
    version = latest(spark, world.src())

    before = spark_now(spark)
    result = world.load("APPEND_LOAD", run_id="run-init")
    after = spark_now(spark)

    expected = with_version(snapshot_rows(spark, world.src(), version, BUSINESS), version)
    actual = table_rows(spark, world.tgt())
    assert_same_rows(expected, actual, [*BUSINESS, SV], label="initial target")
    assert len(actual) == 4

    assert column_types(spark, world.tgt()) == {"id": "int", "name": "string", **METADATA_TYPES}
    assert metadata_problems(actual, BUSINESS, run_id="run-init") == []
    (ingested,) = {row["__x_ingestion_date"] for row in actual}
    assert before - dt.timedelta(seconds=2) <= ingested <= after + dt.timedelta(seconds=2)

    props = properties(spark, world.tgt())
    assert props["handuflow.sourceVersion"] == str(version)
    assert props["handuflow.loadType"] == "APPEND_LOAD"
    assert props["handuflow.sourceTableId"] == table_id(spark, world.src())

    target_history = history(spark, world.tgt())
    assert [e["operation"] for e in target_history] == ["CREATE TABLE AS SELECT", *VACUUM]
    created = log_configuration(spark, world.tgt(), 0)
    assert created is not None
    assert created.get("handuflow.sourceVersion") == str(version)
    assert created.get("handuflow.loadType") == "APPEND_LOAD"
    assert created.get("handuflow.sourceTableId") == table_id(spark, world.src())

    staged = table_rows(spark, staging_identifier(world))
    assert_same_rows(actual, staged, [*BUSINESS, *METADATA], label="staging")

    assert result.success and result.load_type == "APPEND_LOAD"
    assert result.load_mode == "INITIAL"
    assert (result.records_read, result.records_inserted, result.records_written) == (4, 4, 4)
    assert (result.records_updated, result.records_deleted) == (0, 0)
    assert result.source_version == version
    assert result.target_version == latest(spark, world.tgt())


def test_several_insert_commits_are_appended_once_each_with_their_commit_version(
    world: World,
) -> None:
    """Incremental load appends the inserts of L+1..V, duplicates included.

    docs/load-types.md, APPEND_LOAD: "Incremental load: the change feed rows with
    _change_type = insert for versions L+1 … V." "__x_source_version: Source commit version
    the row came from". "Writing the target: staging rows are appended in one commit."
    Step 7 records handuflow.sourceVersion = V "in one ALTER TABLE commit right after the
    data commit". Rows loaded earlier are not touched.
    """

    spark = world.spark
    _initial(world, [(1, "a"), (2, "b")], run_id="run-1")
    last = latest(spark, world.src())
    initial_rows = table_rows(spark, world.tgt())
    target_before = latest(spark, world.tgt())

    world.insert(SCHEMA, [(3, "c"), (2, "b")])  # an exact copy of a loaded row
    world.insert(SCHEMA, [(4, "d"), (4, "d")])  # a duplicate inside one commit
    world.insert(SCHEMA, [(5, None)])
    version = latest(spark, world.src())

    result = world.load("APPEND_LOAD", run_id="run-2")

    appended = inserted_by_commit(spark, world.src(), last + 1, version, BUSINESS)
    assert len(appended) == 5
    expected = with_version(snapshot_rows(spark, world.src(), last, BUSINESS), last) + appended
    actual = table_rows(spark, world.tgt())
    assert_same_rows(expected, actual, [*BUSINESS, SV], label="target after incremental")

    new_rows = [row for row in actual if row["__x_run_id"] == "run-2"]
    assert_same_rows(appended, new_rows, [*BUSINESS, SV], label="rows of run-2")
    assert metadata_problems(new_rows, BUSINESS, run_id="run-2") == []
    old_rows = [row for row in actual if row["__x_run_id"] != "run-2"]
    assert_same_rows(initial_rows, old_rows, [*BUSINESS, *METADATA], label="untouched rows")
    assert min(r["__x_ingestion_date"] for r in new_rows) > max(
        r["__x_ingestion_date"] for r in old_rows
    )

    assert operations_after(spark, world.tgt(), target_before) == [
        "WRITE",
        "SET TBLPROPERTIES",
        *VACUUM,
    ]
    write = history(spark, world.tgt())[target_before + 1]
    assert write["parameters"].get("mode") == "Append"
    assert properties(spark, world.tgt())["handuflow.sourceVersion"] == str(version)
    staged = table_rows(spark, staging_identifier(world))
    assert_same_rows(new_rows, staged, [*BUSINESS, *METADATA], label="staging")

    assert result.load_mode == "INCREMENTAL"
    assert (result.records_read, result.records_inserted, result.records_written) == (5, 5, 5)
    assert result.source_version == version
    assert result.target_version == latest(spark, world.tgt())


def test_updates_deletes_and_merge_updates_are_ignored_and_reported(world: World, caplog) -> None:
    """Updates and deletes are not appended; a WARNING lists exactly those commits.

    docs/load-types.md, APPEND_LOAD: "Updates and deletes in the source are ignored by
    design. If the range holds update or delete changes, the load logs a WARNING listing
    those commit versions." records_read = "the change feed rows" ("Reference").
    """

    spark = world.spark
    _initial(world, [(1, "a"), (2, "b"), (3, "c")])
    last = latest(spark, world.src())

    world.sql(f"UPDATE {world.src()} SET name = 'a1' WHERE id = 1")
    v_update = latest(spark, world.src())
    world.insert(SCHEMA, [(4, "d")])
    world.sql(f"DELETE FROM {world.src()} WHERE id = 2")
    v_delete = latest(spark, world.src())
    world.sql(
        f"MERGE INTO {world.src()} t USING (SELECT 3 AS id, 'c3' AS name UNION ALL "
        "SELECT 6 AS id, 'f' AS name) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET name = s.name WHEN NOT MATCHED THEN INSERT *"
    )
    v_merge = latest(spark, world.src())
    world.insert(SCHEMA, [(7, "g")])
    version = latest(spark, world.src())

    result = world.load("APPEND_LOAD", run_id="run-2")

    appended = inserted_by_commit(spark, world.src(), last + 1, version, BUSINESS, merge_key=["id"])
    assert sorted(r["id"] for r in appended) == [4, 6, 7]
    expected = with_version(snapshot_rows(spark, world.src(), last, BUSINESS), last) + appended
    assert_same_rows(expected, table_rows(spark, world.tgt()), [*BUSINESS, SV], label="target")

    messages = [m for m in warnings_of(caplog, world) if "not append-only" in m]
    assert len(messages) == 1, warnings_of(caplog, world)
    assert str([v_update, v_delete, v_merge]) in messages[0]

    feed_rows = change_feed_row_count(spark, world.src(), last + 1, version)
    assert feed_rows == 8  # 2 (update) + 1 + 1 (delete) + 3 (merge: pre, post, insert) + 1
    assert (result.records_read, result.records_inserted) == (feed_rows, 3)


def test_overwrite_of_the_source_appends_every_new_row_again(world: World, caplog) -> None:
    """An overwrite = delete of every old row + insert of every new row: rows appended again.

    docs/load-types.md, APPEND_LOAD: "An overwrite of the source shows up as a delete of
    every old row and an insert of every new row, so its rows are appended again." The
    overwrite commit is listed in the not-append-only WARNING.
    """

    spark = world.spark
    _initial(world, [(1, "a"), (2, "b")])
    last = latest(spark, world.src())
    world.sql(f"INSERT OVERWRITE TABLE {world.src()} VALUES (1, 'a'), (9, 'z')")
    v_overwrite = latest(spark, world.src())
    world.insert(SCHEMA, [(10, "y")])
    version = latest(spark, world.src())

    result = world.load("APPEND_LOAD", run_id="run-2")

    appended = inserted_by_commit(spark, world.src(), last + 1, version, BUSINESS)
    assert sorted((r["id"], r[SV]) for r in appended) == [
        (1, v_overwrite),
        (9, v_overwrite),
        (10, version),
    ]
    expected = with_version(snapshot_rows(spark, world.src(), last, BUSINESS), last) + appended
    assert_same_rows(expected, table_rows(spark, world.tgt()), [*BUSINESS, SV], label="target")
    messages = [m for m in warnings_of(caplog, world) if "not append-only" in m]
    assert len(messages) == 1 and str([v_overwrite]) in messages[0], messages
    assert result.records_inserted == 3
    assert result.records_read == change_feed_row_count(spark, world.src(), last + 1, version)


def test_repeated_runs_on_an_unchanged_source_write_nothing(world: World) -> None:
    """L == V: nothing is written to staging or target; a successful 0-row result.

    docs/load-types.md, step 4: "L == V: the source is unchanged. Nothing is written to
    staging or target. The result is a successful LoadResult with 0 rows." load_mode
    UNCHANGED ("Reference").
    """

    spark = world.spark
    _initial(world, [(1, "a"), (2, "b")])
    world.insert(SCHEMA, [(3, "c")])
    world.load("APPEND_LOAD", run_id="run-1")
    version = latest(spark, world.src())
    staging = staging_identifier(world)
    target_history = history(spark, world.tgt())
    staging_history = history(spark, staging)
    rows = table_rows(spark, world.tgt())
    props = properties(spark, world.tgt())

    for attempt in ("run-2", "run-3"):
        result = world.load("APPEND_LOAD", run_id=attempt)
        assert result.success and result.load_mode == "UNCHANGED", result
        assert (result.records_read, result.records_inserted, result.records_written) == (0, 0, 0)
        assert result.source_version == version
        assert result.target_version == target_history[-1]["version"]

    assert history(spark, world.tgt()) == target_history
    assert history(spark, staging) == staging_history
    assert properties(spark, world.tgt()) == props
    assert_same_rows(rows, table_rows(spark, world.tgt()), [*BUSINESS, *METADATA])


def test_metadata_only_source_commits_append_nothing(world: World, caplog) -> None:
    """A change range with no data changes (SET TBLPROPERTIES, OPTIMIZE) appends nothing.

    docs/load-types.md: incremental load = "the change feed rows with _change_type =
    insert for versions L+1 … V"; such commits have none. Progress is still recorded
    (step 7: handuflow.sourceVersion = V). Invariant, not stated in docs: no data commit
    and no "not append-only" warning for commits that change no rows.
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a")])
    world.insert(SCHEMA, [(2, "b")])
    world.insert(SCHEMA, [(3, "c")])
    world.load("APPEND_LOAD", run_id="run-1")
    rows = table_rows(spark, world.tgt())
    target_before = latest(spark, world.tgt())

    world.sql(f"ALTER TABLE {world.src()} SET TBLPROPERTIES ('qa.note' = 'metadata only')")
    world.sql(f"OPTIMIZE {world.src()}")
    version = latest(spark, world.src())
    assert operations_after(spark, world.src(), version - 2) == ["SET TBLPROPERTIES", "OPTIMIZE"]

    result = world.load("APPEND_LOAD", run_id="run-2")

    assert result.success and result.load_mode == "INCREMENTAL", result
    assert (result.records_read, result.records_inserted, result.records_written) == (0, 0, 0)
    assert result.source_version == version
    assert_same_rows(rows, table_rows(spark, world.tgt()), [*BUSINESS, *METADATA])
    assert "WRITE" not in operations_after(spark, world.tgt(), target_before)
    assert properties(spark, world.tgt())["handuflow.sourceVersion"] == str(version)
    assert [m for m in warnings_of(caplog, world) if "not append-only" in m] == []


def test_composite_key_nulls_and_duplicates_are_appended_unmatched(world: World) -> None:
    """APPEND_LOAD does not match on keys: null and repeated key values load as they are.

    docs/load-types.md, "Keys": "INCREMENTAL_CDC and SCD_TYPE_2 match on the key and refuse
    bad keys ... APPEND_LOAD does not match on keys." So no NULL_KEY, DUPLICATE_KEY or
    KEY_COLUMN_MISSING for APPEND_LOAD, and every row is kept.
    """

    spark = world.spark
    schema = "k1 INT, k2 STRING, v STRING"
    columns = ["k1", "k2", "v"]
    world.create_source(
        schema, [(1, "x", "a"), (1, "x", "a2"), (None, "y", "b"), (2, None, "c"), (2, None, "c")]
    )
    first = world.load("APPEND_LOAD", run_id="run-1", composite_key=["k1", "k2"])
    assert first.success and first.records_inserted == 5
    last = latest(spark, world.src())

    world.insert(schema, [(1, "x", "a3"), (None, None, "d")])
    world.sql(f"UPDATE {world.src()} SET v = 'c2' WHERE k1 = 2")
    version = latest(spark, world.src())
    second = world.load("APPEND_LOAD", run_id="run-2", composite_key=["k1", "not_a_column"])

    assert second.success and second.records_inserted == 2
    expected = with_version(snapshot_rows(spark, world.src(), last, columns), last)
    expected += inserted_by_commit(spark, world.src(), last + 1, version, columns)
    assert_same_rows(expected, table_rows(spark, world.tgt()), [*columns, SV], label="target")


def test_changes_committed_during_a_load_wait_for_the_next_run(world: World, monkeypatch) -> None:
    """Every read uses the pinned V; later commits are loaded by the next run, once.

    docs/load-types.md, step 1: "Read the source's latest Delta version V once. Every read
    of the source in this load uses V ... Changes committed while the load runs are picked
    up by the next run."
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    initial_change_set = AppendLoadStrategy._initial_change_set
    probe = AppendLoadStrategy._probe_change_feed

    def late_initial(self, snapshot, context):
        world.insert(SCHEMA, [(100, "late-initial")])
        return initial_change_set(self, snapshot, context)

    def late_probe(self, start, end):
        world.insert(SCHEMA, [(101, "late-incremental")])
        return probe(self, start, end)

    v0 = latest(spark, world.src())
    monkeypatch.setattr(AppendLoadStrategy, "_initial_change_set", late_initial)
    first = world.load("APPEND_LOAD", run_id="run-1")
    monkeypatch.undo()
    assert first.source_version == v0
    assert properties(spark, world.tgt())["handuflow.sourceVersion"] == str(v0)
    assert_same_rows(
        with_version(snapshot_rows(spark, world.src(), v0, BUSINESS), v0),
        table_rows(spark, world.tgt()),
        [*BUSINESS, SV],
        label="initial load ignores the late commit",
    )

    world.insert(SCHEMA, [(3, "c")])
    v1 = latest(spark, world.src())
    monkeypatch.setattr(AppendLoadStrategy, "_probe_change_feed", late_probe)
    second = world.load("APPEND_LOAD", run_id="run-2")
    monkeypatch.undo()
    assert second.source_version == v1
    assert sorted(r["id"] for r in table_rows(spark, world.tgt())) == [1, 2, 3, 100]

    third = world.load("APPEND_LOAD", run_id="run-3")
    final = latest(spark, world.src())
    assert third.source_version == final and third.records_inserted == 1

    expected = with_version(snapshot_rows(spark, world.src(), v0, BUSINESS), v0)
    expected += inserted_by_commit(spark, world.src(), v0 + 1, final, BUSINESS)
    actual = table_rows(spark, world.tgt())
    assert_same_rows(expected, actual, [*BUSINESS, SV], label="every row once")
    assert_same_rows(snapshot_rows(spark, world.src(), final, BUSINESS), actual, BUSINESS)


def test_update_only_range_reports_zero_rows_written(world: World) -> None:
    """Regression for QA defect C33 (fixed) (APPEND_LOAD side): when the range holds only UPDATE commits, nothing is
    appended (Delta skips the empty append commit) but LoadResult reports the previous
    target commit's metrics as this load's records_inserted / records_written.

    docs/load-types.md, "Reference / LoadResult": "records_inserted ... What the target
    commit did"; "records_written: Rows written to the target: inserted plus updated".
    Delta VACUUM logging (spark.databricks.delta.vacuum.logging.enabled) is switched off
    here, as it is on stores where Delta does not enable it, so the target's latest
    commit before the load is the initial CREATE TABLE AS SELECT. Data integrity is
    checked first.
    """

    spark = world.spark
    key = "spark.databricks.delta.vacuum.logging.enabled"
    previous = spark.conf.get(key, None)
    spark.conf.set(key, "false")
    try:
        _initial(world, [(1, "a"), (2, "b"), (3, "c")])
        rows = table_rows(spark, world.tgt())
        target_before = latest(spark, world.tgt())
        assert history(spark, world.tgt())[-1]["operation"] == "CREATE TABLE AS SELECT"
        world.sql(f"UPDATE {world.src()} SET name = 'z' WHERE id = 2")
        version = latest(spark, world.src())

        result = world.load("APPEND_LOAD", run_id="run-1")
    finally:
        if previous is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, previous)

    assert result.success and result.load_mode == "INCREMENTAL", result
    assert_same_rows(rows, table_rows(spark, world.tgt()), [*BUSINESS, *METADATA])
    assert operations_after(spark, world.tgt(), target_before) == ["SET TBLPROPERTIES"]
    assert properties(spark, world.tgt())["handuflow.sourceVersion"] == str(version)
    assert (result.records_inserted, result.records_written) == (0, 0), result
