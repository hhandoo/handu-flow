"""A column widened before, at the edge of and inside a range that holds altered values."""

from __future__ import annotations

from typing import Any

import pytest
from hf_qa_helpers import World, latest_version
from hf_qa_tracker_helpers import (
    ALL,
    FD,
    FE,
    FF,
    NOON,
    SCHEMA,
    SHOWN,
    TWICE,
    VALID,
    Tracker,
    feed_alters_something,
    goose_bay,  # noqa: F401 - autouse fixture
    merge,
    row,
    set_property,
    text,
)

REFUSALS = {"HF-LOAD-012", "HF-LOAD-019"}


def enforced(**types: str) -> Any:
    from handuflow.data_flow_manager.dataclass.enforce_schema import EnforceSchema, SchemaField

    return EnforceSchema(
        type="struct",
        fields=[SchemaField(name=name, type=kind, nullable=True) for name, kind in types.items()],
    )


WIDE = {"id": "long", "name": "string", "d": "date", "ts": "timestamp", "n": "long"}


def start(world: World, load_type: str, **specs: Any) -> Tracker:
    world.create_source(SCHEMA)
    set_property(world, "delta.enableDeletionVectors", "false")
    set_property(world, "delta.enableTypeWidening", "true")
    run = Tracker(world, load_type, specs=specs)
    run.commit(
        f"INSERT INTO {world.src()} VALUES {row(1, FF)}, {row(2, VALID)}, "
        f"{row(3, day='1582-10-10')}, {row(4, micros=TWICE)}, {row(5)}"
    )
    return run


def altered_changes(run: Tracker, base: int, n: int) -> None:
    """Inserts, a MERGE, an update and a delete with values the feed alters."""

    world, src = run.world, run.world.src()
    run.commit(
        f"INSERT INTO {src} VALUES {row(base, FE, n=n)}, {row(base + 1, VALID, '1582-10-05', n=n)}, "
        f"{row(base + 2, micros=TWICE, n=n)}, {row(base + 3, n=n)}",
        f"id BETWEEN {base} AND {base + 3}",
    )
    run.commit(
        merge(world, row(1, FD, n=n), row(base + 4, FF, n=n), row(base + 5, VALID, n=n)),
        f"id IN ({base + 4}, {base + 5})",
    )
    run.commit(f"UPDATE {src} SET d = DATE'1582-10-11' WHERE id = 3")


@pytest.mark.parametrize("load_type", ALL)
@pytest.mark.parametrize("column", ["n", "id"])
def test_widening_between_altered_changes(world: World, load_type: str, column: str) -> None:
    """enforce_schema already gives the target the wide types. The load is exact or refused;
    after a refusal the snapshot comparison (only inserts for APPEND_LOAD) must be exact."""

    run = start(world, load_type, enforce_schema=enforced(**WIDE))
    run.load()
    src = world.src()
    wide = 5_000_000_000
    if load_type == "APPEND_LOAD":  # no update: the comparison would append its new version
        run.commit(f"INSERT INTO {src} VALUES {row(10, FE)}, {row(11, VALID)}", "id IN (10, 11)")
    else:
        altered_changes(run, 10, 7)
    first = latest_version(world.spark, src)
    world.sql(f"ALTER TABLE {src} ALTER COLUMN {column} TYPE BIGINT")
    new_id, new_n = (wide, 1) if column == "id" else (30, wide)
    run.commit(
        f"INSERT INTO {src} VALUES {row(new_id, FF, '1582-10-14', TWICE, new_n)}, "
        f"{row(new_id + 1, VALID, n=new_n)}",
        f"id IN ({new_id}, {new_id + 1})",
    )
    if load_type != "APPEND_LOAD":
        run.commit(f"DELETE FROM {src} WHERE id = 2")
    feed_alters_something(world, first + 2)  # from the insert after the ALTER TABLE on
    if run.load(REFUSALS) is not None:
        run.ask_for_comparison()
        run.load()
    run.commit(f"INSERT INTO {src} VALUES {row(40, FE)}", "id = 40")
    run.load()


@pytest.mark.parametrize("load_type", ALL)
def test_widening_as_the_first_commit_of_the_range(world: World, load_type: str) -> None:
    run = start(world, load_type, enforce_schema=enforced(**WIDE))
    run.load()
    world.sql(f"ALTER TABLE {world.src()} ALTER COLUMN n TYPE BIGINT")
    altered_changes(run, 10, 5_000_000_000)
    run.load(REFUSALS)


@pytest.mark.parametrize("load_type", ALL)
def test_widening_without_enforce_schema_is_refused(world: World, load_type: str) -> None:
    """docs/load-types.md: a type change fails with SCHEMA_CHANGE_INCOMPATIBLE."""

    run = start(world, load_type)
    run.load()
    altered_changes(run, 10, 3)
    world.sql(f"ALTER TABLE {world.src()} ALTER COLUMN n TYPE BIGINT")
    altered_changes(run, 20, 5_000_000_000)
    assert run.load({"HF-LOAD-019"}) == "HF-LOAD-019"


@pytest.mark.parametrize("load_type", ALL)
def test_files_from_before_a_widening_to_timestamp_ntz(world: World, load_type: str) -> None:
    """DATE 1582-10-10 widened to TIMESTAMP_NTZ before L. The range updates and deletes rows of
    the old files and inserts more; no type changes in it, so every load must be exact."""

    shown = tuple("CAST(d AS STRING)" if item == "unix_date(d)" else item for item in SHOWN)
    run = start(world, load_type)
    run.shown = shown
    src = world.src()
    # Delta does not add this table feature to an existing table by itself.
    set_property(world, "delta.feature.timestampNtz", "supported")
    world.sql(f"ALTER TABLE {src} ALTER COLUMN d TYPE TIMESTAMP_NTZ")
    world.sql(f"ALTER TABLE {src} ALTER COLUMN n TYPE BIGINT")
    run.load()
    run.commit(f"UPDATE {src} SET n = 5000000000 WHERE id IN (3, 4)")
    run.commit(f"DELETE FROM {src} WHERE id = 1")
    run.commit(
        f"INSERT INTO {src} VALUES "
        f"(10, {text(FE)}, TIMESTAMP_NTZ'1582-10-07 12:34:56.789', timestamp_micros({TWICE}), 1), "
        f"(11, {text(VALID)}, TIMESTAMP_NTZ'1582-10-15 00:00:00', timestamp_micros({NOON}), 2)",
        "id IN (10, 11)",
    )
    run.load()
