"""FULL_LOAD decisions on source versions and target ownership: recreated sources (C37),
L > V, a restored source, LOAD_TYPE_MISMATCH, unmanaged targets, non-Delta formats (C39)."""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_qa_full_helpers import (  # noqa: F401 - hf_qa_full_fast_listing is an autouse fixture
    FULL,
    P_LOAD_TYPE,
    P_SOURCE_TABLE_ID,
    P_SOURCE_VERSION,
    attempt,
    business_schema,
    fingerprint,
    full_manifest,
    handuflow_properties,
    hf_qa_full_fast_listing,
    history,
    run_manifest,
    schema_of,
    staging_tables,
    table_exists,
    table_format,
    table_id,
)
from hf_qa_helpers import (
    Project,
    World,
    assert_same_rows,
    feed_yaml,
    latest_version,
    snapshot,
    table_rows,
)

from handuflow import HanduflowError
from handuflow.data_flow_manager.load_strategy.full_load import FullLoadStrategy

SCHEMA = "id INT, name STRING, amount INT"
COLUMNS = ["id", "name", "amount"]


def _source_with_commits(world: World, rows_per_commit: list[list[tuple]]) -> int:
    """Create the source (version 0) and append one commit per list; return the last version."""
    world.create_source(SCHEMA)
    for rows in rows_per_commit:
        world.insert(SCHEMA, rows)
    return latest_version(world.spark, world.src())


def _recreate_source(world: World, rows_per_commit: list[list[tuple]]) -> int:
    world.sql(f"DROP TABLE {world.src()}")
    return _source_with_commits(world, rows_per_commit)


def test_recreated_source_at_a_lower_version_is_reloaded(world: World) -> None:
    """Regression for QA defect C37 (fixed). docs/load-types.md "Reference / Table properties": handuflow.sourceTableId
    "Delta table id of the source. If it changes, the source was recreated: FULL_LOAD
    reloads, the other load types fail with SOURCE_VERSION_REGRESSED." A FULL_LOAD source
    dropped and recreated (new id, versions restart below L) must be reloaded, recording
    the new V and the new table id. (Step 4 says L > V fails, but the table-properties rule
    is the FULL_LOAD-specific one, and "Choosing a load type" recommends FULL_LOAD for a
    source that "is fully rewritten each time".)"""
    spark = world.spark
    last = _source_with_commits(world, [[(1, "a", 1)], [(2, "b", 2)], [(3, "c", 3)]])
    assert last == 3
    world.load(FULL)
    old_id = table_id(spark, world.src())

    new_version = _recreate_source(world, [[(10, "new", 100), (11, "newer", 110)]])
    assert new_version == 1
    new_id = table_id(spark, world.src())
    assert new_id != old_id

    result = world.load(FULL)

    assert result.load_mode == "RELOAD"
    assert result.source_version == new_version
    assert_same_rows(
        snapshot(spark, world.src(), new_version), table_rows(spark, world.tgt()), COLUMNS
    )
    assert handuflow_properties(spark, world.tgt()) == {
        P_LOAD_TYPE: FULL,
        P_SOURCE_VERSION: str(new_version),
        P_SOURCE_TABLE_ID: new_id,
    }


def test_recreated_source_at_the_same_version_is_reloaded(world: World) -> None:
    """QA-REFUTES C37 for V == L only. docs/load-types.md handuflow.sourceTableId: "If it
    changes, the source was recreated: FULL_LOAD reloads". When the recreated source
    reaches the same version as L, the changed id is detected and the target is reloaded
    with the new rows (the code checks the id for any V >= L), so the outcome of C37
    depends only on whether the new version number is below L."""
    spark = world.spark
    last = _source_with_commits(world, [[(1, "a", 1)], [(2, "b", 2)]])
    world.load(FULL)
    old_id = table_id(spark, world.src())

    new_version = _recreate_source(world, [[(20, "x", 1)], [(21, "y", 2)]])
    assert new_version == last
    assert table_id(spark, world.src()) != old_id

    result = world.load(FULL)

    assert result.load_mode == "RELOAD"
    assert_same_rows(
        snapshot(spark, world.src(), new_version), table_rows(spark, world.tgt()), COLUMNS
    )
    assert handuflow_properties(spark, world.tgt())[P_SOURCE_TABLE_ID] == table_id(
        spark, world.src()
    )


def test_recreated_source_is_not_reported_unchanged_when_its_id_cannot_be_read(
    world: World, monkeypatch
) -> None:
    """Regression for QA defect C37 (fixed) (variant). docs/load-types.md handuflow.sourceTableId: "If it changes,
    the source was recreated: FULL_LOAD reloads." Invariant, not stated in docs: a load
    that cannot read the source's table id (fault injected: DESCRIBE DETAIL of the source
    raises, while the source itself stays readable) must not report success with a stale
    target. Recreated source at V == L: acceptable outcomes are a HanduflowError with the
    target unchanged, or a reload to the new rows; UNCHANGED with the old rows is not."""
    spark = world.spark
    _source_with_commits(world, [[(1, "a", 1)], [(2, "b", 2)]])
    world.load(FULL)
    new_version = _recreate_source(world, [[(50, "recreated", 5)], [(51, "recreated", 6)]])
    target_before = fingerprint(spark, world.tgt())

    original_describe = FullLoadStrategy._describe_table

    def describe(self, table):
        if table.table_identifier == self.load_manifest.source_address.table_identifier:
            raise RuntimeError("QA injected: DESCRIBE DETAIL of the source failed")
        return original_describe(self, table)

    monkeypatch.setattr(FullLoadStrategy, "_describe_table", describe)

    outcome = attempt(lambda: world.load(FULL))

    if outcome.error is not None:
        assert isinstance(outcome.error, HanduflowError), repr(outcome.error)
        assert fingerprint(spark, world.tgt()) == target_before
    else:
        assert outcome.result is not None
        assert outcome.result.load_mode != "UNCHANGED", "recreated source reported UNCHANGED"
        assert_same_rows(
            snapshot(spark, world.src(), new_version), table_rows(spark, world.tgt()), COLUMNS
        )


def test_recorded_version_above_the_source_version_fails_regressed(world: World) -> None:
    """docs/load-types.md step 4: "L > V: the source went back in time ... The load fails with
    SOURCE_VERSION_REGRESSED" (HF-LOAD-010), and step 3 "Any failure stops the load before
    anything is written". Same source table id, L set above V: the target and the staging
    table stay as they were."""
    spark = world.spark
    version = _source_with_commits(world, [[(1, "a", 1), (2, "b", 2)]])
    world.load(FULL)
    world.sql(
        f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES ('{P_SOURCE_VERSION}' = '{version + 5}')"
    )
    target_before = fingerprint(spark, world.tgt())
    staging = f"{world.staging_db}.{staging_tables(spark, world.staging_db)[0]}"
    staging_before = fingerprint(spark, staging)

    with pytest.raises(HanduflowError) as raised:
        world.load(FULL)

    assert raised.value.code == "HF-LOAD-010"
    assert fingerprint(spark, world.tgt()) == target_before
    assert fingerprint(spark, staging) == staging_before


def test_restored_source_is_reloaded_to_the_restored_snapshot(world: World) -> None:
    """docs/load-types.md step 4 ("L < V ... FULL_LOAD reloads the snapshot at V"): a RESTORE
    of the source is a new, higher version, so the target takes the restored rows."""
    spark = world.spark
    _source_with_commits(world, [[(1, "a", 1)], [(2, "b", 2)], [(3, "c", 3)]])
    world.sql(f"UPDATE {world.src()} SET name = 'updated' WHERE id = 1")
    world.load(FULL)
    world.sql(f"RESTORE TABLE {world.src()} TO VERSION AS OF 1")
    restored = latest_version(spark, world.src())

    result = world.load(FULL)

    assert result.load_mode == "RELOAD"
    assert result.source_version == restored
    assert_same_rows(
        snapshot(spark, world.src(), 1), snapshot(spark, world.src(), restored), COLUMNS
    )
    assert_same_rows(snapshot(spark, world.src(), 1), table_rows(spark, world.tgt()), COLUMNS)


@pytest.mark.parametrize("other", ["SCD_TYPE_2", "APPEND_LOAD", "INCREMENTAL_CDC"])
def test_target_managed_by_another_load_type_is_refused(world: World, other: str) -> None:
    """docs/load-types.md "Preconditions": "An existing target was loaded by the same load
    type (handuflow.loadType) | all | load | LOAD_TYPE_MISMATCH" (HF-LOAD-013); "It refuses
    a target that another load type manages. This stops, for example, a FULL_LOAD feed from
    overwriting SCD_TYPE_2 history." Nothing is written: target and staging untouched."""
    spark = world.spark
    _source_with_commits(world, [[(1, "a", 1)]])
    world.sql(f"CREATE DATABASE IF NOT EXISTS {world.target_db}")
    world.sql(
        f"CREATE TABLE {world.tgt()} (id INT, history STRING) USING DELTA TBLPROPERTIES "
        f"('{P_LOAD_TYPE}' = '{other}', '{P_SOURCE_VERSION}' = '0')"
    )
    world.sql(f"INSERT INTO {world.tgt()} VALUES (1, 'keep me'), (2, 'and me')")
    before = fingerprint(spark, world.tgt())

    with pytest.raises(HanduflowError) as raised:
        world.load(FULL)

    assert raised.value.code == "HF-LOAD-013"
    assert fingerprint(spark, world.tgt()) == before
    assert staging_tables(spark, world.staging_db) == []


def test_existing_unmanaged_target_is_replaced(world: World) -> None:
    """docs/load-types.md "Preconditions": "FULL_LOAD still replaces an existing target that
    has no handuflow.loadType, as it always has." (TARGET_NOT_MANAGED applies to the other
    load types only.) The old table's schema and rows are replaced by the source copy and
    the progress properties are recorded."""
    spark = world.spark
    version = _source_with_commits(world, [[(1, "a", 1), (2, "b", 2)]])
    world.sql(f"CREATE DATABASE IF NOT EXISTS {world.target_db}")
    world.sql(f"CREATE TABLE {world.tgt()} (legacy STRING) USING DELTA")
    world.sql(f"INSERT INTO {world.tgt()} VALUES ('old row')")

    result = world.load(FULL)

    assert result.success is True
    assert result.load_mode == "INITIAL"
    assert business_schema(schema_of(spark, world.tgt())) == schema_of(spark, world.src(), version)
    assert_same_rows(snapshot(spark, world.src(), version), table_rows(spark, world.tgt()), COLUMNS)
    assert handuflow_properties(spark, world.tgt())[P_LOAD_TYPE] == FULL
    assert handuflow_properties(spark, world.tgt())[P_SOURCE_VERSION] == str(version)


def test_non_delta_target_format_still_records_progress(world: World) -> None:
    """Regression for QA defect C39 (fixed). docs/load-types.md step 7 "Record progress. Set the target properties
    handuflow.sourceVersion = V and handuflow.loadType", step 4 "L == V ... Nothing is
    written", LoadResult "target_version | The target's Delta version after the load";
    docs/CONFIGURATION.md "format is the table format" (validation only requires delta for
    the change-feed types). A FULL_LOAD with target.format 'parquet' must either be refused
    before writing, or record its progress (so an unchanged re-run writes nothing). Today
    it writes a Delta table, silently skips the properties and reports target_version -1."""
    spark = world.spark
    version = _source_with_commits(world, [[(1, "a", 1), (2, "b", 2)]])
    manifest = full_manifest(world, target_format="parquet")

    first = attempt(lambda: run_manifest(world, manifest, "parquet-1"))

    if first.error is not None:
        assert isinstance(first.error, HanduflowError), repr(first.error)
        assert not table_exists(spark, world.tgt())
        return
    assert first.result is not None and first.result.success is True
    assert_same_rows(snapshot(spark, world.src(), version), table_rows(spark, world.tgt()), COLUMNS)
    recorded = handuflow_properties(spark, world.tgt())
    assert recorded.get(P_LOAD_TYPE) == FULL, (recorded, table_format(spark, world.tgt()))
    assert recorded.get(P_SOURCE_VERSION) == str(version), recorded
    assert first.result.target_version == latest_version(spark, world.tgt())
    before = fingerprint(spark, world.tgt())
    second = run_manifest(world, manifest, "parquet-2")
    assert second.load_mode == "UNCHANGED"
    assert fingerprint(spark, world.tgt()) == before


def test_non_delta_target_format_through_the_orchestrator(world: World, tmp_path: Path) -> None:
    """Regression for QA defect C39 (fixed). Same contract as above, end to end: docs/CONFIGURATION.md requires a delta
    format only "For the three change-feed types", so a FULL_LOAD feed with target.format
    'parquet' passes validation. Then either the run is refused (stage VALIDATION, nothing
    written) or the target records handuflow.loadType / handuflow.sourceVersion and a
    second run with an unchanged source writes nothing (docs/load-types.md steps 4 and 7)."""
    spark = world.spark
    version = _source_with_commits(world, [[(1, "a", 1), (2, "b", 2)]])
    feed = feed_yaml("pq_feed", FULL, (world.source_db, "src"), (world.target_db, "tgt"))
    feed["target"]["format"] = "parquet"
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed("pq.yml", feed)

    first = project.run(spark)

    if not first.success:
        assert str(first.stage).upper().endswith("VALIDATION"), first
        assert not table_exists(spark, world.tgt())
        return
    recorded = handuflow_properties(spark, world.tgt())
    assert recorded.get(P_LOAD_TYPE) == FULL, (recorded, table_format(spark, world.tgt()))
    assert recorded.get(P_SOURCE_VERSION) == str(version), recorded
    before = fingerprint(spark, world.tgt())
    second = project.run(spark)
    assert second.success is True
    assert fingerprint(spark, world.tgt()) == before, history(spark, world.tgt())


def test_non_delta_source_reports_version_minus_one_and_stays_a_copy(world: World) -> None:
    """docs/load-types.md LoadResult "source_version | The pinned source version V (-1 for a
    FULL_LOAD source without a Delta version)"; "FULL_LOAD | An exact copy of the source".
    A parquet source has no Delta id, so no handuflow.sourceTableId is recorded, and the
    target equals the source."""
    spark = world.spark
    world.sql(f"CREATE TABLE {world.src()} (id INT, name STRING, amount INT) USING PARQUET")
    world.sql(f"INSERT INTO {world.src()} VALUES (1, 'a', 1), (2, 'b', 2)")
    manifest = full_manifest(world, source_format="parquet")

    first = run_manifest(world, manifest, "pq-1")

    assert first.source_version == -1
    assert first.records_read == first.records_written == 2
    assert_same_rows(table_rows(spark, world.src()), table_rows(spark, world.tgt()), COLUMNS)
    assert P_SOURCE_TABLE_ID not in handuflow_properties(spark, world.tgt())
