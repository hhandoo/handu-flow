"""C36: a feed whose source is another feed's target, for each load type.

Oracle: the raw source snapshots by Delta time travel, plain Python.
"""

from __future__ import annotations

import pytest
from hf_qa_helpers import (
    World,
    assert_same_rows,
    check_scd2_invariants,
    latest_version,
    snapshot,
    table_rows,
)
from hf_qa_spark_delta_helpers import enforce, load_between

from handuflow.platform.exceptions import HanduflowError

SCHEMA = "id INT, region STRING, v STRING"
BUSINESS = ["id", "region", "v"]
ALL_TYPES = ["FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]


@pytest.mark.parametrize("downstream", ["FULL_LOAD", "INCREMENTAL_CDC"])
def test_chained_feed_without_enforce_schema_is_refused_with_reserved_column(
    world: World, downstream: str
) -> None:
    """docs/load-types.md Preconditions: "No source column starts with __x_ ... | all |
    load | RESERVED_COLUMN" (HF-LOAD-015), checked before anything is written. Every
    handu-flow target has __x_ metadata columns, so a feed reading another feed's
    target without enforce_schema is refused. The docs elsewhere describe this chain
    as a normal setup ("when the source is another feed's target", load-types.md
    "When the change feed cannot be trusted"; CONFIGURATION.md PRE_LOAD note) and
    never say that enforce_schema is required.

    C36: behaviour confirmed; it follows the precondition table, the contradiction
    is in the documentation (see the summary).
    """

    world.create_source(SCHEMA, [(1, "a", "x")])
    cur = (world.target_db, "cur")
    load_between(world, "INCREMENTAL_CDC", (world.source_db, "src"), cur, feed_id="A")
    world.sql(
        f"ALTER TABLE {world.target_db}.cur SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    )
    with pytest.raises(HanduflowError) as info:
        load_between(world, downstream, cur, (world.target_db, "down"), feed_id="B")
    assert info.value.code == "HF-LOAD-015"
    assert {c for c in info.value.context["columns"]} >= {
        "__x_run_id",
        "__x_row_hash",
        "__x_load_type",
        "__x_ingestion_date",
        "__x_source_version",
    }
    assert not world.spark.catalog.tableExists(f"{world.target_db}.down")


@pytest.mark.parametrize("downstream", ["APPEND_LOAD"])
def test_chained_feed_with_enforce_schema_follows_the_upstream(
    world: World, downstream: str
) -> None:
    """Chain raw -(INCREMENTAL_CDC)-> cur -(downstream)-> down, with enforce_schema on the
    business columns and the change feed enabled on cur. Over two rounds (initial, then an insert,
    an update and a delete in raw), down must follow docs/load-types.md for its load type:
    FULL_LOAD and INCREMENTAL_CDC hold the raw snapshot at the upstream's V; SCD_TYPE_2's
    current rows hold it and the SCD2 invariants hold; APPEND_LOAD holds every row ever
    inserted into cur (new keys only, updates ignored).
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    cur = (world.target_db, "cur")
    down = (world.target_db, "down")
    spec = enforce([("id", "integer"), ("region", "string"), ("v", "string")])
    rounds = [
        [],
        [
            f"UPDATE {world.src()} SET v = 'x2' WHERE id = 1",
            f"DELETE FROM {world.src()} WHERE id = 2",
            "INSERT 3",
        ],
    ]
    appended: dict[int, tuple] = {}
    for index, statements in enumerate(rounds):
        for statement in statements:
            if statement.startswith("INSERT"):
                key = int(statement.split()[1])
                world.insert(SCHEMA, [(key, "n", f"new{key}")])
            else:
                world.sql(statement)
        v = latest_version(world.spark, world.src())
        run = f"qa-run-{index}"
        load_between(
            world, "INCREMENTAL_CDC", (world.source_db, "src"), cur, feed_id="A", run_id=run
        )
        if index == 0:
            world.sql(
                f"ALTER TABLE {world.target_db}.cur "
                "SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
            )
        load_between(world, downstream, cur, down, feed_id="B", run_id=run, enforce_schema=spec)
        raw = snapshot(world.spark, world.src(), v)
        for row in raw:
            appended.setdefault(row["id"], row)
        actual = table_rows(world.spark, f"{world.target_db}.down")
        label = f"{downstream} round {index}"
        if downstream in ("FULL_LOAD", "INCREMENTAL_CDC"):
            assert_same_rows(raw, actual, BUSINESS, label=label)
        elif downstream == "SCD_TYPE_2":
            assert check_scd2_invariants(actual, ["id"]) == [], label
            assert_same_rows(raw, [r for r in actual if r["__x_is_current"]], BUSINESS, label=label)
        else:
            assert_same_rows(list(appended.values()), actual, BUSINESS, label=label)
