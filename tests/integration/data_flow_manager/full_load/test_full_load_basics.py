"""Stage 7: FullLoadStrategy replaces the target with the source.

Data goes source -> staging table (with run metadata columns) -> target, and
the target records which source version it holds.
"""

from __future__ import annotations

from hf_full_load_helpers import METADATA_COLUMNS, RUN_ID, Rig

ROWS = [(1, "ann"), (2, "bob"), (3, "cy")]


def test_first_load_copies_every_source_row_to_the_target(rig: Rig) -> None:
    """
    The target holds exactly the source rows.
    """
    rig.write_source(ROWS)

    rig.load()

    assert rig.rows(rig.target, "id", "name") == ROWS


def test_target_namespace_is_created_when_missing(rig: Rig) -> None:
    """
    The target database does not exist yet; the load creates it.
    """
    rig.write_source(ROWS)
    assert not rig.spark.catalog.databaseExists(rig.target_db)

    rig.load()

    assert rig.spark.catalog.databaseExists(rig.target_db)


def test_target_records_source_version_and_load_type(rig: Rig) -> None:
    """
    handuflow.sourceVersion and handuflow.loadType are set on the target.
    """
    rig.write_source(ROWS)
    rig.write_source([(4, "dee")], mode="append")

    rig.load()

    assert rig.property(rig.target, "handuflow.sourceVersion") == str(rig.delta_version(rig.source))
    assert rig.property(rig.target, "handuflow.loadType") == "FULL_LOAD"


def test_staging_table_holds_the_rows_with_run_metadata(rig: Rig) -> None:
    """
    Staging has the source columns plus run id, row hash, load type and ingestion time.
    """
    rig.write_source(ROWS)

    rig.load()

    assert rig.columns(rig.staging) == ["id", "name", *METADATA_COLUMNS]
    assert rig.rows(rig.staging, "id", "name") == ROWS
    meta = rig.rows(rig.staging, "__x_run_id", "__x_load_type")
    assert set(meta) == {(RUN_ID, "FULL_LOAD")}
    assert rig.spark.table(rig.staging).where("__x_ingestion_date IS NULL").count() == 0


def test_row_hash_is_a_stable_sha256_of_the_row(rig: Rig) -> None:
    """
    The same row always hashes the same; different rows hash differently.
    """
    rig.write_source([(1, "ann"), (1, "ann"), (2, "ann"), (1, None)])

    rig.load()

    hashes = [h for (h,) in rig.rows(rig.staging, "__x_row_hash")]
    assert all(len(h) == 64 and all(c in "0123456789abcdef" for c in h) for h in hashes)
    by_row = {}
    for row in rig.spark.table(rig.staging).collect():
        by_row.setdefault((row["id"], row["name"]), set()).add(row["__x_row_hash"])
    assert all(len(found) == 1 for found in by_row.values())
    assert len({next(iter(found)) for found in by_row.values()}) == 3


def test_an_empty_source_empties_the_target(rig: Rig) -> None:
    """
    A full load of an empty source leaves an empty target.
    """
    rig.write_source(ROWS)
    rig.load()
    rig.write_source([], "id INT, name STRING")

    rig.load()

    assert rig.rows(rig.target, "id", "name") == []


def test_spark_catalog_addresses_load_too(rig: Rig) -> None:
    """
    An explicit catalog (spark_catalog) works like no catalog.
    """
    rig.write_source(ROWS)

    rig.load(rig.manifest(catalog="spark_catalog"))

    assert rig.rows(rig.target, "id", "name") == ROWS
