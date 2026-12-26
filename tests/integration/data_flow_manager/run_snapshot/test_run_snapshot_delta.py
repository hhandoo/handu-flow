"""The C18 run snapshot resolver and version sandwich against real Delta tables.

Uses the session-wide Hive and Delta ``spark`` fixture of tests/conftest.py. Each
test gets its own database, dropped afterwards.
"""

from __future__ import annotations

import logging
import threading
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from handuflow.data_flow_manager import run_snapshot as resolver
from handuflow.data_flow_manager.dataclass.feed_meta import FeedMeta
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.dataclass.load_manifest import LoadManifest
from handuflow.data_flow_manager.run_snapshot import (
    TableReplacedWhileRead,
    find_moves,
    guard_custom_check,
    guard_custom_selection,
    pin_table,
    resolve_snapshot,
)
from handuflow.dataclasses.address import Address
from handuflow.dataclasses.run_snapshot import PinnedTable, SourceKind, UnpinnedReason
from handuflow.platform.exceptions import (
    DataFlowError,
    DataQualityError,
    DataQualityErrors,
    LoadErrors,
)


@dataclass
class Db:
    spark: SparkSession
    name: str
    logger: logging.Logger

    def address(self, table: str, table_format: str = "delta", *, alias: bool = False) -> Address:
        if alias:  # the same table, spelled differently
            return Address("spark_catalog", (self.name.upper(),), table.upper(), table_format)
        return Address(None, (self.name,), table, table_format)

    def fq(self, table: str) -> str:
        return f"{self.name}.{table}"

    def delta(self, table: str, rows: int = 3) -> int:
        self.spark.sql(f"CREATE TABLE {self.fq(table)} (id INT, v STRING) USING DELTA")
        values = ", ".join(f"({i}, 'r{i}')" for i in range(rows))
        self.spark.sql(f"INSERT INTO {self.fq(table)} VALUES {values}")
        return self.latest(table)

    def latest(self, table: str) -> int:
        row = self.spark.sql(f"DESCRIBE HISTORY {self.fq(table)} LIMIT 1").first()
        assert row is not None
        return int(row["version"])

    def commit(self, table: str) -> None:
        self.spark.sql(f"INSERT INTO {self.fq(table)} VALUES (NULL, 'late')")

    def manifest(
        self,
        feed_id: str,
        source: Address,
        target: str,
        depends_on: list[str] | None = None,
    ) -> LoadManifest:
        return LoadManifest(
            feed_meta=FeedMeta(unique_identifier=feed_id, depends_on=depends_on or []),
            source_address=source,
            target_address=self.address(target),
            load_type="FULL_LOAD",
            feed_specs=FeedSpecs(),
        )

    def resolve(self, manifests: list[LoadManifest], pre_load: tuple[str, ...] = ()):
        return resolve_snapshot(
            self.spark, manifests, run_id="run-1", logger=self.logger, pre_load_feeds=pre_load
        )


@pytest.fixture
def db(spark: SparkSession) -> Iterator[Db]:
    previous = spark.conf.get("spark.sql.shuffle.partitions")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    name = f"hf_snap_{uuid.uuid4().hex[:8]}"
    spark.sql(f"CREATE DATABASE {name}")
    logger = logging.getLogger(f"hf_test_run_snapshot.{name}")
    logger.setLevel(logging.INFO)
    yield Db(spark, name, logger)
    spark.sql(f"DROP DATABASE IF EXISTS {name} CASCADE")
    spark.conf.set("spark.sql.shuffle.partitions", previous)


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]


def test_pinned_reads_stay_identical_while_a_writer_commits(db: Db) -> None:
    pinned_at = db.delta("src")
    snapshot = db.resolve([db.manifest("a", db.address("src"), "tgt")], pre_load=("a",))
    pin = snapshot.source("a")
    assert pin is not None and pin.version == pinned_at and pin.table_id
    assert snapshot.check_pin("a") is pin
    assert snapshot.feeds["a"].kind is SourceKind.PINNED

    def pinned_rows() -> list[tuple[object, object]]:
        frame = db.spark.read.format("delta").option("versionAsOf", pin.version).table(db.fq("src"))
        return sorted((row["id"], row["v"]) for row in frame.collect())

    # The writer commits twice before the check reads and twice more before the
    # load reads, so both pinned reads happen while it is committing.
    committed_two = threading.Event()
    check_done = threading.Event()
    committed_four = threading.Event()
    errors: list[BaseException] = []

    def writer() -> None:
        try:
            db.commit("src")
            db.commit("src")
            committed_two.set()
            if not check_done.wait(timeout=300):
                raise TimeoutError("the check read never finished")
            db.commit("src")
            db.commit("src")
        except BaseException as error:  # noqa: BLE001 - reported by the assertion below
            errors.append(error)
        finally:
            committed_two.set()
            committed_four.set()

    thread = threading.Thread(target=writer)
    thread.start()
    assert committed_two.wait(timeout=300)
    assert db.latest("src") == pinned_at + 2
    check_read = pinned_rows()  # what a PRE_LOAD check reads
    check_done.set()
    assert committed_four.wait(timeout=300)
    load_read = pinned_rows()  # what the load reads
    thread.join(timeout=300)
    assert errors == []
    assert db.latest("src") == pinned_at + 4
    assert check_read == load_read == [(0, "r0"), (1, "r1"), (2, "r2")]
    # The latest data differs: the pin, not the latest version, decides what is read.
    assert db.spark.table(db.fq("src")).count() == 7


def test_chained_and_undeclared_chain_sources(db: Db, caplog: pytest.LogCaptureFixture) -> None:
    db.delta("raw")
    mid_version = db.delta("mid")  # A's target exists before the run
    manifests = [
        db.manifest("a", db.address("raw"), "mid"),
        db.manifest("b", db.address("mid", alias=True), "gold_b", depends_on=["a"]),
        db.manifest("c", db.address("mid"), "gold_c"),  # reads A's target, no depends_on
        db.manifest("d", db.address("gold_b"), "gold_d", depends_on=["b"]),  # transitive
    ]
    with caplog.at_level(logging.INFO, logger=db.logger.name):
        snapshot = db.resolve(manifests, pre_load=("b", "c"))

    b = snapshot.feeds["b"]
    assert b.kind is SourceKind.CHAINED and b.upstream_feed == "a"
    assert snapshot.source("b") is None  # the load pins A's output when it starts
    check_pin = snapshot.check_pin("b")
    assert check_pin is not None and check_pin.version == mid_version

    c = snapshot.feeds["c"]
    assert c.kind is SourceKind.PINNED and c.undeclared_writer == "a"
    assert snapshot.source("c") is check_pin  # one pin per table, whatever the alias

    d = snapshot.feeds["d"]
    assert d.kind is SourceKind.CHAINED and d.upstream_feed == "b"
    gold_b = snapshot.check_pin("d")
    assert gold_b is not None and gold_b.unpinned_reason is UnpinnedReason.MISSING

    warnings = _warnings(caplog)
    assert any("feed b" in w and "before feed a loads it" in w for w in warnings)
    assert any(
        "feed c" in w and "not in its depends_on" in w and "nothing orders" in w for w in warnings
    )
    # d has no PRE_LOAD checks: no chained warning, and a missing source is not a warning.
    assert not any("feed d" in w for w in warnings)
    infos = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    assert sum("pinned source" in m for m in infos) == 2  # raw and mid, each read once
    assert any(f"at version {mid_version}" in m and "b, c" in m for m in infos)


def test_views_and_non_delta_sources_are_unpinned_with_a_warning(
    db: Db, caplog: pytest.LogCaptureFixture
) -> None:
    db.delta("base")
    db.spark.sql(f"CREATE VIEW {db.fq('base_v')} AS SELECT * FROM {db.fq('base')}")
    db.spark.sql(f"CREATE TABLE {db.fq('pq')} (id INT) USING PARQUET")
    manifests = [
        db.manifest("view", db.address("base_v"), "t1"),
        db.manifest("parquet_as_delta", db.address("pq"), "t2"),
        db.manifest("parquet", db.address("pq", "parquet", alias=True), "t3"),
        db.manifest("missing", db.address("nope"), "t4"),
        db.manifest("quiet_view", db.address("base_v", alias=True), "t5"),
    ]
    with caplog.at_level(logging.INFO, logger=db.logger.name):
        snapshot = db.resolve(manifests, pre_load=("view", "parquet_as_delta", "missing"))

    reasons = {
        feed_id: (pin.version, pin.unpinned_reason)
        for feed_id in snapshot.feeds
        if (pin := snapshot.source(feed_id)) is not None
    }
    assert reasons == {
        "view": (None, UnpinnedReason.VIEW),
        "parquet_as_delta": (None, UnpinnedReason.NOT_DELTA),
        "parquet": (None, UnpinnedReason.NOT_DELTA),
        "missing": (None, UnpinnedReason.MISSING),
        "quiet_view": (None, UnpinnedReason.VIEW),
    }
    assert all(feed.kind is SourceKind.UNPINNED for feed in snapshot.feeds.values())
    warnings = _warnings(caplog)
    assert any("feed view" in w and "cannot be pinned" in w for w in warnings)
    assert any("feed parquet_as_delta" in w for w in warnings)
    assert not any("feed missing" in w for w in warnings)  # left to the usual not-found errors
    assert not any("feed quiet_view" in w for w in warnings)  # no PRE_LOAD checks: INFO only


def test_delta_history_failure_is_source_unreadable(
    db: Db, monkeypatch: pytest.MonkeyPatch
) -> None:
    db.delta("src")

    def broken(spark: SparkSession, table_identifier: str) -> int:
        raise RuntimeError("history read failed")

    monkeypatch.setattr(resolver, "_latest_version", broken)
    with pytest.raises(DataFlowError) as raised:
        db.resolve([db.manifest("a", db.address("src"), "tgt")])
    assert raised.value.error is LoadErrors.SOURCE_UNREADABLE
    assert isinstance(raised.value.cause, RuntimeError)
    assert raised.value.context["feed_ids"] == ("a",)


def test_pin_follows_a_replaced_table(db: Db) -> None:
    db.delta("src")
    address = db.address("src")
    identity = ("spark_catalog", (db.name,), "src")
    first = pin_table(db.spark, address, identity)
    db.spark.sql(f"DROP TABLE {db.fq('src')}")
    db.delta("src", rows=1)
    second = pin_table(db.spark, address, identity)
    assert first.table_id != second.table_id


def test_undeclared_writer_that_depends_on_the_reader_is_ordered_after_it(
    db: Db, caplog: pytest.LogCaptureFixture
) -> None:
    db.delta("raw")
    db.delta("shared")
    manifests = [
        db.manifest("r", db.address("shared"), "out_r"),  # reads what w writes
        db.manifest("w", db.address("raw"), "shared", depends_on=["r"]),
    ]
    with caplog.at_level(logging.INFO, logger=db.logger.name):
        snapshot = db.resolve(manifests)
    assert snapshot.feeds["r"].undeclared_writer == "w"
    (warning,) = [w for w in _warnings(caplog) if "feed r" in w]
    assert "this feed is loaded before feed w, which depends on it" in warning
    assert "nothing orders" not in warning


@pytest.mark.parametrize(
    "address",
    [
        Address("hf_no_such_catalog", ("db",), "t", "delta"),  # REQUIRES_SINGLE_PART_NAMESPACE
        Address("spark_catalog", ("a", "b"), "t", "delta"),  # raw Py4JJavaError from DESCRIBE
        Address("spark_catalog", ("hf_no_such_db",), "t", "delta"),  # TABLE_OR_VIEW_NOT_FOUND
    ],
    ids=["unknown-catalog", "multi-part-namespace", "missing-namespace"],
)
def test_sources_dq_reports_as_table_not_found_are_missing(db: Db, address: Address) -> None:
    # The data quality checks report these as TABLE_NOT_FOUND, so the snapshot must
    # leave them MISSING (to the usual not-found errors), not raise SOURCE_UNREADABLE.
    identity = ("x", (), "t")
    pin = pin_table(db.spark, address, identity, feed_ids=("a",))
    assert pin.unpinned_reason is UnpinnedReason.MISSING
    snapshot = db.resolve([db.manifest("a", address, "tgt")], pre_load=("a",))
    assert snapshot.feeds["a"].kind is SourceKind.UNPINNED
    assert find_moves(db.spark, [PinnedTable(identity, address.table_identifier, 1, "id")], "x")


def test_other_describe_failures_are_source_unreadable(
    db: Db, monkeypatch: pytest.MonkeyPatch
) -> None:
    db.delta("src")
    real_sql = db.spark.sql

    def failing_sql(query: str, *args: object, **kwargs: object):  # type: ignore[no-untyped-def]
        if query.startswith("DESCRIBE DETAIL"):
            raise RuntimeError("permission denied")
        return real_sql(query, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(db.spark, "sql", failing_sql)
    with pytest.raises(DataFlowError) as raised:
        pin_table(db.spark, db.address("src"), ("x", (), "src"))
    assert raised.value.error is LoadErrors.SOURCE_UNREADABLE
    assert isinstance(raised.value.cause, RuntimeError)


def _replace_during_version_read(db: Db, monkeypatch: pytest.MonkeyPatch, times: int) -> list[int]:
    """Drop and recreate src inside the first ``times`` version reads."""

    real = resolver._latest_version
    calls: list[int] = []

    def replacing(spark: SparkSession, table_identifier: str) -> int | None:
        calls.append(1)
        if len(calls) <= times:
            db.spark.sql(f"DROP TABLE {db.fq('src')}")
            db.delta("src", rows=1 + len(calls))
        return real(spark, table_identifier)

    monkeypatch.setattr(resolver, "_latest_version", replacing)
    return calls


def test_pin_is_read_again_when_the_table_is_replaced_during_the_read(
    db: Db, monkeypatch: pytest.MonkeyPatch
) -> None:
    db.delta("src")
    calls = _replace_during_version_read(db, monkeypatch, times=1)
    pin = pin_table(db.spark, db.address("src"), ("x", (), "src"))
    assert len(calls) == 2
    detail = db.spark.sql(f"DESCRIBE DETAIL {db.fq('src')}").first()
    assert detail is not None
    assert pin.table_id == detail["id"] and pin.version == db.latest("src")
    rows = db.spark.read.format("delta").option("versionAsOf", pin.version).table(db.fq("src"))
    assert rows.count() == 2  # the table recreated in the first read


def test_table_replaced_during_every_read_is_unreadable_and_a_move(
    db: Db, monkeypatch: pytest.MonkeyPatch
) -> None:
    db.delta("src")
    pin = pin_table(db.spark, db.address("src"), ("x", (), "src"))
    _replace_during_version_read(db, monkeypatch, times=4)
    with pytest.raises(DataFlowError) as raised:
        pin_table(db.spark, db.address("src"), ("x", (), "src"))
    assert raised.value.error is LoadErrors.SOURCE_UNREADABLE
    assert isinstance(raised.value.cause, TableReplacedWhileRead)

    (move,) = find_moves(db.spark, [pin], "after")
    assert move.replaced and move.seen_version is None and move.seen_table_id is None


# ------------------------------------------------------------ version sandwich


def test_sandwich_passes_when_nothing_moves(db: Db) -> None:
    db.delta("src")
    snapshot = db.resolve([db.manifest("a", db.address("src"), "tgt")])
    pin = snapshot.tables[next(iter(snapshot.tables))]
    count = guard_custom_check(
        db.spark,
        [pin],
        lambda: db.spark.sql(f"SELECT * FROM {db.fq('src')}").count(),
        feed_id="a",
        check="custom",
    )
    assert count == 3


def test_sandwich_detects_a_commit_while_the_check_runs(db: Db) -> None:
    pinned_at = db.delta("src")
    snapshot = db.resolve([db.manifest("a", db.address("src"), "tgt")])
    pin = snapshot.source("a")
    assert pin is not None

    def check() -> int:
        first = db.spark.sql(f"SELECT * FROM {db.fq('src')}").count()
        db.commit("src")  # a writer commits between the check's two queries
        return first + db.spark.sql(f"SELECT * FROM {db.fq('src')} WHERE id IS NULL").count()

    with pytest.raises(DataQualityError) as raised:
        guard_custom_check(db.spark, [pin], check, feed_id="a", check="custom")
    error = raised.value
    assert error.error is DataQualityErrors.SOURCE_CHANGED_DURING_CHECK
    assert error.recoverable
    assert error.context["moves"] == (
        {
            "table": pin.display_name,
            "when": "after",
            "pinned_version": pinned_at,
            "seen_version": pinned_at + 1,
            "replaced": False,
        },
    )
    assert error.context["moved_identities"] == (pin.identity,)


def test_sandwich_does_not_run_the_sql_after_a_move_since_the_pin(db: Db) -> None:
    db.delta("src")
    snapshot = db.resolve([db.manifest("a", db.address("src"), "tgt")])
    pin = snapshot.source("a")
    assert pin is not None
    db.commit("src")
    ran: list[bool] = []

    with pytest.raises(DataFlowError) as raised:
        guard_custom_selection(db.spark, [pin], lambda: ran.append(True), feed_id="a")
    assert ran == []
    assert raised.value.error is LoadErrors.SOURCE_CHANGED_SINCE_CHECKS
    assert raised.value.context["moves"][0]["when"] == "before"


def test_sandwich_detects_a_replaced_table(db: Db) -> None:
    db.delta("src")
    snapshot = db.resolve([db.manifest("a", db.address("src"), "tgt")])
    pin = snapshot.source("a")
    assert pin is not None
    db.spark.sql(f"DROP TABLE {db.fq('src')}")
    db.delta("src")  # the same version number again, but another table

    with pytest.raises(DataFlowError) as raised:
        guard_custom_selection(db.spark, [pin], lambda: None, feed_id="a")
    (move,) = raised.value.context["moves"]
    assert move["replaced"] is True

    db.spark.sql(f"DROP TABLE {db.fq('src')}")
    with pytest.raises(DataFlowError) as gone:
        guard_custom_selection(db.spark, [pin], lambda: None, feed_id="a")
    assert gone.value.context["moves"][0]["seen_version"] is None


def test_sandwich_ignores_unpinned_tables_and_propagates_errors(db: Db) -> None:
    db.delta("base")
    db.spark.sql(f"CREATE VIEW {db.fq('base_v')} AS SELECT * FROM {db.fq('base')}")
    snapshot = db.resolve([db.manifest("v", db.address("base_v"), "tgt")])
    view_pin = snapshot.source("v")
    assert view_pin is not None and not view_pin.is_pinned
    db.commit("base")
    assert guard_custom_check(db.spark, [view_pin], lambda: 1, feed_id="v", check="c") == 1

    def failing() -> int:
        raise ZeroDivisionError("user SQL failed")

    with pytest.raises(ZeroDivisionError):
        guard_custom_check(db.spark, [view_pin], failing, feed_id="v", check="c")


@pytest.mark.parametrize("table_format", ["csv", "delta"], ids=["declared", "declared_as_delta"])
@pytest.mark.parametrize("view", [False, True], ids=["table", "view"])
def test_files_added_during_the_session_are_seen(
    db: Db, tmp_path: Path, table_format: str, view: bool
) -> None:
    """Spark keeps the file list of such a table: a second run loaded the old rows."""

    folder = tmp_path / "landing"
    folder.mkdir()
    (folder / "one.csv").write_text("1,a\n", encoding="utf-8")
    db.spark.sql(f"CREATE TABLE {db.fq('files')} (id INT, v STRING) USING csv LOCATION '{folder}'")
    name = "files"
    if view:
        db.spark.sql(f"CREATE VIEW {db.fq('seen')} AS SELECT * FROM {db.fq('files')}")
        name = "seen"
    manifests = [db.manifest("a", db.address(name, table_format), "t")]

    def resolve() -> None:
        resolve_snapshot(db.spark, manifests, run_id="r", logger=db.logger)

    resolve()
    assert db.spark.table(db.fq(name)).count() == 1
    (folder / "two.csv").write_text("2,b\n", encoding="utf-8")
    resolve()
    assert db.spark.table(db.fq(name)).count() == 2


def test_a_missing_source_that_is_not_delta_is_left_to_its_load(
    db: Db, caplog: pytest.LogCaptureFixture
) -> None:
    manifests = [db.manifest("a", db.address("nowhere", "csv"), "t")]
    resolve_snapshot(db.spark, manifests, run_id="r", logger=db.logger)
    assert "could not refresh" not in caplog.text
