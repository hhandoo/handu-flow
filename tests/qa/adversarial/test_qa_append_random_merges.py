"""Random MERGEs (insert, update, delete, copied rows) without a unique column.

Values come from a tiny pool of texts that look alike in the change feed, so duplicates and
look-alikes are frequent. No column is a number or a time, so no range protects the
"nothing altered in the files" shortcut; the partitioned case has paths with + % and blanks.

A Python model holds the table and the rows each commit inserts. It is checked against the
source with time travel at every commit. Each load must append exactly the inserted rows, or
be refused with HF-LOAD-012 and write nothing.
"""

from __future__ import annotations

import random
from collections import Counter
from typing import Any

import pytest
from hf_qa_helpers import World, latest_version

from handuflow.platform.exceptions import DataFlowError

ROUNDS = 5
NAMES = ["FF", "FE", "EFBFBD", "61FF", "61FE", "78", None]
ITEMS = [None, (), ("FF",), ("FE",), ("FF", None), ("EFBFBD", None)]
DAYS = ["1582-10-06", "1582-10-14", "1582-10-15", "2020-01-01", None]
PARTS = ["a+b", "50% c", "d e/f=g:h", "é"]
SHOWN = "k, hex(name), transform(items, x -> hex(x)), CAST(d AS STRING), p"

Record = tuple[str, str | None, tuple[str | None, ...] | None, str | None, str]


def text(value: str | None) -> str:
    return "CAST(NULL AS STRING)" if value is None else f"CAST(X'{value}' AS STRING)"


def literal(record: Record) -> str:
    k, name, items, day, part = record
    array = (
        "CAST(NULL AS ARRAY<STRING>)"
        if items is None
        else f"CAST(array({', '.join(text(item) for item in items)}) AS ARRAY<STRING>)"
    )
    date = "CAST(NULL AS DATE)" if day is None else f"DATE'{day}'"
    return f"'{k}', {text(name)}, {array}, {date}, '{part}'"


def held(world: World, relation: str) -> Counter[Any]:
    found = world.spark.sql(f"SELECT {SHOWN} FROM {relation}").collect()
    return Counter((r[0], r[1], None if r[2] is None else tuple(r[2]), r[3], r[4]) for r in found)


def record(rng: random.Random, k: str) -> Record:
    # Mostly one field varies, so that whole rows are often equal or look alike.
    return (
        k,
        rng.choice(NAMES),
        rng.choice(ITEMS) if rng.random() < 0.2 else None,
        rng.choice(DAYS) if rng.random() < 0.2 else None,
        PARTS[int(k[1:]) % len(PARTS)],
    )


@pytest.mark.parametrize(
    ("vectors", "partitioned", "seed"), [(False, False, 11), (False, True, 12), (True, False, 13)]
)
def test_random_merges(world: World, vectors: bool, partitioned: bool, seed: int) -> None:
    rng = random.Random(seed)
    src = world.create_source(
        "k STRING, name STRING, items ARRAY<STRING>, d DATE, p STRING",
        partitioned_by=("p",) if partitioned else (),
    )
    world.sql(
        f"ALTER TABLE {src} SET TBLPROPERTIES "
        f"('delta.enableDeletionVectors' = '{str(vectors).lower()}')"
    )
    model = [record(rng, f"k{rng.randrange(6)}") for _ in range(10)]
    first = " UNION ALL ".join(f"SELECT {literal(r)}" for r in model)
    world.sql(f"INSERT INTO {src} SELECT /*+ COALESCE(1) */ * FROM ({first})")
    assert world.load("APPEND_LOAD", run_id="run-0").success
    target = Counter(model)
    assert held(world, world.tgt()) == target
    outcomes: list[str] = []
    for n in range(1, ROUNDS + 1):
        actions = {f"k{i}": rng.choice("UDCC") for i in range(6)}
        new = record(rng, "k0")
        inserted = [record(rng, f"k{rng.randrange(6)}") for _ in range(rng.randint(1, 3))]
        source = [
            f"SELECT '{key}' AS m, '{action}' AS act, {literal(new)}"
            for key, action in actions.items()
            if action != "C"
        ] + [f"SELECT 'none{i}', 'I', {literal(r)}" for i, r in enumerate(inserted)]
        # A changed key that is not in the table must not be inserted: act tells them apart.
        world.sql(
            f"MERGE INTO {src} t USING (SELECT * FROM ({' UNION ALL '.join(source)}) "
            "AS s(m, act, k, name, items, d, p)) s ON t.k = s.m "
            "WHEN MATCHED AND s.act = 'U' THEN UPDATE SET name = s.name "
            "WHEN MATCHED AND s.act = 'D' THEN DELETE "
            "WHEN NOT MATCHED AND s.act = 'I' THEN INSERT (k, name, items, d, p) "
            "VALUES (s.k, s.name, s.items, s.d, s.p)"
        )
        model = [
            (r[0], new[1], *r[2:]) if actions[r[0]] == "U" else r
            for r in model
            if actions[r[0]] != "D"
        ] + inserted
        version = latest_version(world.spark, src)
        assert held(world, f"{src} VERSION AS OF {version}") == Counter(model), "oracle"
        label = f"seed {seed}, round {n}, inserted {inserted}"
        try:
            world.load("APPEND_LOAD", run_id=f"run-{n}")
        except DataFlowError as error:
            assert error.code == "HF-LOAD-012", f"{label}: {error}"
            assert held(world, world.tgt()) == target, label
            outcomes.append("refused")
            # Start again from the snapshot, as the documentation says.
            world.sql(f"DROP TABLE {world.tgt()}")
            assert world.load("APPEND_LOAD", run_id=f"run-{n}b").success
            target = Counter(model)
        else:
            target += Counter(inserted)
            outcomes.append("loaded")
        assert held(world, world.tgt()) == target, label
    assert "loaded" in outcomes, "every load was refused: the seed tests nothing"
