"""Follow a source through many commits and loads; compare every load row by row.

Expected rows come from Delta time travel of the source, as bytes, days and microseconds.
Nothing here calls handu-flow's own hashing, matching or change-set code.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

import pytest
from hf_qa_helpers import World, latest_version, table_property
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from handuflow.platform.exceptions import HanduflowError

ALL = ["APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]
SCHEMA = "id INT, name STRING, d DATE, ts TIMESTAMP, n INT"
# Exact values: bytes, days and microseconds, never what Python or Java makes of them.
SHOWN = ("id", "hex(CAST(name AS BINARY))", "unix_date(d)", "unix_micros(ts)", "CAST(n AS STRING)")
FF, FE, FD, VALID, PLAIN = "FF", "FE", "FD", "EFBFBD", "61"
DAY = "2024-01-01"
NOON = 1_704_110_400_000_000  # 2024-01-01T12:00:00Z
TWICE = -2_208_988_801_000_000  # in an hour America/Goose_Bay went through twice
NOT_OPTIMIZE = ("OPTIMIZE", "VACUUM START", "VACUUM END")


@pytest.fixture(autouse=True)
def goose_bay(spark: SparkSession) -> Iterator[None]:
    """The JVM time zone in which the change feed alters the timestamp TWICE."""

    zones = spark._jvm.java.util.TimeZone
    before = zones.getDefault()
    zones.setDefault(zones.getTimeZone("America/Goose_Bay"))
    yield
    zones.setDefault(before)


def text(value: str) -> str:
    return f"CAST(X'{value}' AS STRING)"


def row(id_: int, name: str = PLAIN, day: str = DAY, micros: int = NOON, n: int = 0) -> str:
    return f"({id_}, {text(name)}, DATE'{day}', timestamp_micros({micros}), {n})"


def history(world: World) -> list[Any]:
    rows = world.spark.sql(f"DESCRIBE HISTORY {world.src()}").collect()
    return sorted(rows, key=lambda r: r["version"])


@dataclass
class Tracker:
    """Runs loads and holds what the target must hold, from the source by time travel only."""

    world: World
    load_type: str
    shown: tuple[str, ...] = SHOWN
    specs: dict[str, Any] = field(default_factory=dict)
    appended: Counter = field(default_factory=Counter)  # (row, source version)
    pending: Counter = field(default_factory=Counter)  # inserted since the last load
    current: dict[Any, tuple] = field(default_factory=dict)
    closed: Counter = field(default_factory=Counter)  # (row, deleted?)
    loads: int = 0
    refusal: str = ""

    def rows(self, frame: DataFrame, *more: str) -> list[tuple]:
        return [tuple(r) for r in frame.selectExpr(*self.shown, *more).collect()]

    def source(self, version: int, where: str = "true") -> list[tuple]:
        return self.rows(
            self.world.spark.read.format("delta")
            .option("versionAsOf", version)
            .table(self.world.src())
            .where(where)
        )

    def commit(self, statement: str, inserted: str | None = None) -> int:
        """Run one statement; note the rows it inserted, read at its own version."""

        self.world.sql(statement)
        version = max(
            r["version"] for r in history(self.world) if r["operation"] not in NOT_OPTIMIZE
        )
        if inserted is not None:
            found = self.source(version, inserted)
            assert found, f"the statement inserted no row: {statement}"
            self.pending.update((item, version) for item in found)
        return version

    def state(self) -> tuple:
        target = self.world.tgt()
        spark = self.world.spark
        rows = Counter(tuple(map(str, r)) for r in spark.table(target).collect())
        return (
            latest_version(spark, target),
            rows,
            table_property(spark, target, "handuflow.sourceVersion"),
        )

    def load(self, refusals: frozenset[str] | set[str] = frozenset()) -> str | None:
        """Load; the target must be exact, or (only with a code of ``refusals``) unchanged.

        Returns the code of a refusal. Any other error, a raw Spark one included, fails."""

        self.loads += 1
        first = self.loads == 1
        version = latest_version(self.world.spark, self.world.src())
        before = None if first else self.state()
        try:
            result = self.world.load(self.load_type, run_id=f"run-{self.loads}", **self.specs)
        except HanduflowError as error:
            self.refusal = str(error)
            assert error.code in refusals, f"refused with {error.code}: {error}"
            assert self.state() == before, "a refused load changed the target"
            return error.code
        assert result.success and result.source_version == version
        self.verify(version, first, result.load_mode)
        return None

    def verify(self, version: int, first: bool, mode: str) -> None:
        target = self.world.spark.table(self.world.tgt())
        at_v = self.source(version)
        if self.load_type == "APPEND_LOAD":
            if first:
                self.appended = Counter((item, version) for item in at_v)
            elif mode == "SNAPSHOT_COMPARISON":  # every row counts as of V
                self.appended.update((item, version) for item, _ in self.pending.elements())
            else:
                self.appended.update(self.pending)
            self.pending.clear()
            actual = Counter(
                (item[:-1], item[-1]) for item in self.rows(target, "__x_source_version")
            )
            self.same(self.appended, actual)
            return
        new = {item[0]: item for item in at_v}
        assert len(new) == len(at_v), "oracle: the source has a duplicate key"
        self.pending.clear()
        if self.load_type == "INCREMENTAL_CDC":
            self.same(Counter(new.values()), Counter(self.rows(target)))
            return
        for key, item in self.current.items():
            if new.get(key) != item:
                self.closed[(item, key not in new)] += 1
        self.current = new
        actual = self.rows(target, "__x_is_current", "__x_is_deleted", "__x_valid_to IS NULL")
        self.same(Counter(new.values()), Counter(r[:-3] for r in actual if r[-3]))
        self.same(self.closed, Counter((r[:-3], r[-2]) for r in actual if not r[-3]))
        assert all(r[-3] == r[-1] for r in actual), "current and valid_to disagree"

    def same(self, expected: Counter, actual: Counter) -> None:
        missing, extra = expected - actual, actual - expected
        assert not missing and not extra, (
            f"{self.load_type} load {self.loads}: missing {dict(missing)}, unexpected {dict(extra)}"
        )

    def ask_for_comparison(self) -> None:
        self.world.sql(
            f"ALTER TABLE {self.world.tgt()} SET TBLPROPERTIES "
            "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
        )


def set_property(world: World, name: str, value: str) -> None:
    world.sql(f"ALTER TABLE {world.src()} SET TBLPROPERTIES ('{name}' = '{value}')")


def merge(world: World, update: str, *insert: str) -> str:
    """MERGE that updates the key of ``update`` and inserts the rows of ``insert``."""

    return (
        f"MERGE INTO {world.src()} t USING (SELECT * FROM VALUES {', '.join([update, *insert])} "
        "AS v(id, name, d, ts, n)) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )


def feed_alters_something(world: World, first: int) -> None:
    """The premise: Delta returns a row of the feed from ``first`` on that no version holds."""

    feed = (
        world.spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", first)
        .table(world.src())
        .where(F.col("_change_type").isin("insert", "update_postimage"))
    )
    replaced = "hex(CAST(name AS BINARY)) LIKE '%EFBFBD%'"
    really_so = [
        r["id"] for r in world.spark.table(world.src()).where(replaced).select("id").collect()
    ]
    # Not as a filter: Delta's feed shows a filter the stored bytes, and alters what it returns.
    shown = [r["id"] for r in feed.selectExpr("id", f"{replaced} AS hit").collect() if r["hit"]]
    assert set(shown) - set(really_so), "the feed shows no altered value"
