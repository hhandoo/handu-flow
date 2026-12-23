"""Deterministic randomized property test of INCREMENTAL_CDC.

For each seed: a source over a pool of 50 keys gets 4-6 commits of random inserts,
value updates, same-value updates, deletes, key changes and key swaps (the source keeps
unique keys at every version). The feed loads after a random subset of the commits and
always after the last one. After every load the oracle (hf_qa_cdc_oracle.CdcChecker)
checks the invariant of docs/load-types.md, "INCREMENTAL_CDC": "After every load, the
target's business columns hold exactly the source snapshot at V", plus key uniqueness,
metadata (row hash recomputed in Python, __x_source_version = last commit of the key in
the range), LoadResult counts, staging (one change per key), properties and history.
"""

from __future__ import annotations

import random

import pytest
from hf_qa_cdc_oracle import CdcChecker
from hf_qa_helpers import World

SCHEMA = "id INT, name STRING, qty INT"
POOL = list(range(1, 51))
SEEDS = list(range(5))


def _commit(world: World, rng: random.Random, alive: set[int], step: int) -> str:
    """Make one random source commit; return a description of it."""

    src = world.src()
    free = [k for k in POOL if k not in alive]
    live = sorted(alive)
    kinds = ["insert", "update", "same", "delete", "rekey", "swap"]
    weights = [3, 3, 1, 2, 2, 1]
    while True:
        kind = rng.choices(kinds, weights)[0]
        if kind == "insert" and free:
            ids = rng.sample(free, min(len(free), rng.randint(1, 4)))
            world.insert(SCHEMA, [(k, f"i{step}-{k}", rng.randint(0, 9)) for k in ids])
            alive.update(ids)
            return f"insert {ids}"
        if kind in ("update", "same", "delete") and live:
            ids = rng.sample(live, min(len(live), rng.randint(1, 5)))
            where = f"id IN ({', '.join(map(str, ids))})"
            if kind == "update":
                world.sql(f"UPDATE {src} SET name = 'u{step}', qty = qty + {step} WHERE {where}")
            elif kind == "same":
                world.sql(f"UPDATE {src} SET name = name, qty = qty WHERE {where}")
            else:
                world.sql(f"DELETE FROM {src} WHERE {where}")
                alive.difference_update(ids)
            return f"{kind} {ids}"
        if kind == "rekey" and live and free:
            old, new = rng.choice(live), rng.choice(free)
            world.sql(f"UPDATE {src} SET id = {new} WHERE id = {old}")
            alive.discard(old)
            alive.add(new)
            return f"rekey {old}->{new}"
        if kind == "swap" and len(live) >= 2:
            a, b = rng.sample(live, 2)
            world.sql(
                f"UPDATE {src} SET id = CASE id WHEN {a} THEN {b} ELSE {a} END "
                f"WHERE id IN ({a}, {b})"
            )
            return f"swap {a}<->{b}"


@pytest.mark.parametrize("seed", SEEDS)
def test_random_change_sequences_keep_target_equal_to_source(world: World, seed: int) -> None:
    """Invariant (docs/load-types.md, "INCREMENTAL_CDC"): "After every load, the target's
    business columns hold exactly the source snapshot at V" — checked after every load
    of a random but seeded sequence of commits."""

    rng = random.Random(seed)
    alive = set(rng.sample(POOL, 25))
    world.create_source(SCHEMA, [(k, f"n{k}", rng.randint(0, 9)) for k in sorted(alive)])
    trace: list[str] = [f"seed {seed}"]
    checker = CdcChecker(world, notes=trace)
    checker.load(expect_mode="INITIAL")
    commits = rng.randint(4, 6)
    for step in range(1, commits + 1):
        trace.append(_commit(world, rng, alive, step))
        if step == commits or rng.random() < 0.4:
            trace.append("load")
            result = checker.load(expect_mode="INCREMENTAL")
            assert result.success, trace
    assert sorted(alive) == sorted(r[0] for r in checker.target_rows(["id"])), trace
