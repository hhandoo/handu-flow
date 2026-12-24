"""Helpers of the concurrency QA area (tests/qa/concurrency).

Everything that computes an EXPECTED result here is plain Python over rows read from
the source with Delta time travel (``hf_qa_helpers.snapshot``) or over values the test
itself chose. Nothing calls handu-flow's hashing, change-set or merge code.

handu-flow is only touched to *run* it (``Orchestrator.run()``) and, for fault injection
and exact interleavings, to wrap one of its methods so that a thread waits on a
``threading.Event`` / ``threading.Barrier`` at a precise lifecycle point.
"""

from __future__ import annotations

import hashlib
import json
import logging
import random
import threading
import time
from collections import defaultdict
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from hf_qa_helpers import (
    Project,
    World,
    assert_same_rows,
    change_free_lease_versions,
    close_logger,
    latest_version,
    row_key,
    snapshot,
    table_property,
    table_rows,
)
from pyspark.sql import SparkSession

from handuflow.data_flow_manager.load_strategy.base import LoadStrategy
from handuflow.data_flow_manager.load_strategy.full_load import FullLoadStrategy
from handuflow.data_flow_manager.load_strategy.incremental import IncrementalLoadStrategy

WAIT_SECONDS = 180.0

EVIDENCE_DIR = (
    Path(__file__).resolve().parents[3] / "artifacts" / "enterprise-qa" / "evidence" / "concurrency"
)


def record_evidence(name: str, payload: dict[str, Any]) -> None:
    """Append one JSON line to artifacts/enterprise-qa/evidence/concurrency/<name>.jsonl."""

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    payload = {"recorded_at": time.strftime("%Y-%m-%dT%H:%M:%S"), **payload}
    with open(EVIDENCE_DIR / f"{name}.jsonl", "a", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, default=str, sort_keys=True) + "\n")


# Delta history operations that change a table's rows (or create it).
DATA_OPERATIONS = frozenset(
    {
        "WRITE",
        "MERGE",
        "CREATE TABLE AS SELECT",
        "REPLACE TABLE AS SELECT",
        "CREATE OR REPLACE TABLE AS SELECT",
        "CREATE TABLE",
        "DELETE",
        "UPDATE",
        "TRUNCATE",
        "RESTORE",
    }
)
# Operations a load may add besides its one data commit (progress, maintenance).
SIDE_OPERATIONS = frozenset({"SET TBLPROPERTIES", "VACUUM START", "VACUUM END", "OPTIMIZE"})


# ------------------------------------------------------------------------------ running


@dataclass
class Outcome:
    """What one Orchestrator.run() call produced: a RunResult or an exception."""

    result: Any = None
    error: BaseException | None = None
    seconds: float = 0.0
    thread: str = ""

    @property
    def success(self) -> bool:
        return self.error is None and self.result is not None and bool(self.result.success)


def run_project(
    spark: SparkSession, project: Project, *, close: bool = True, write: bool = True
) -> Outcome:
    """Write the project and run ``Orchestrator.run()`` once; never raises.

    ``close=False`` leaves the run's logger handlers in place (the shared harness'
    ``Project.run`` always closes them, which would break a concurrent run of another
    project that uses the same ``system_name``). ``write=False`` does not rewrite the
    project files: two threads running the same project must not rewrite its files
    while the other one reads them.
    """

    from handuflow import Orchestrator

    if write:
        project.write()
    outcome = Outcome(thread=threading.current_thread().name)
    started = time.monotonic()
    try:
        outcome.result = Orchestrator(spark, str(project.root)).run()
    except Exception as error:  # noqa: BLE001 - the test inspects it
        outcome.error = error
    finally:
        outcome.seconds = time.monotonic() - started
        if close:
            close_logger(project.system_name)
    return outcome


def run_in_threads(
    jobs: Sequence[tuple[str, Callable[[], Outcome]]], *, timeout: float = 600.0
) -> dict[str, Outcome]:
    """Run each job in its own named thread and wait for all of them."""

    outcomes: dict[str, Outcome] = {}
    lock = threading.Lock()

    def target(name: str, job: Callable[[], Outcome]) -> None:
        try:
            outcome = job()
        except BaseException as error:  # noqa: BLE001 - reported to the test
            outcome = Outcome(error=error, thread=name)
        with lock:
            outcomes[name] = outcome

    threads = [
        threading.Thread(target=target, args=(name, job), name=name, daemon=True)
        for name, job in jobs
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout)
    alive = [thread.name for thread in threads if thread.is_alive()]
    assert not alive, f"threads still running after {timeout}s: {alive}"
    return outcomes


def error_chain(error: BaseException | None) -> list[BaseException]:
    chain: list[BaseException] = []
    while error is not None and error not in chain:
        chain.append(error)
        error = error.__cause__
    return chain


# ------------------------------------------------------------------------------ hooks


def feed_of(strategy: LoadStrategy) -> str:
    return strategy.load_manifest.feed_meta.unique_identifier


def wrap_method(
    monkeypatch: pytest.MonkeyPatch,
    cls: type,
    name: str,
    *,
    before: Callable[[str, Any, tuple[Any, ...]], None] | None = None,
    after: Callable[[str, Any, Any], None] | None = None,
) -> None:
    """Wrap ``cls.name`` (a strategy method) with callbacks that get the feed id.

    The wrapper is installed on ``cls`` itself, which must be the class that defines
    the method, so every subclass sees it. monkeypatch removes it after the test.
    """

    assert name in vars(cls), f"{cls.__name__} does not define {name}"
    original = vars(cls)[name]

    def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
        feed = feed_of(self)
        if before is not None:
            before(feed, self, args)
        result = original(self, *args, **kwargs)
        if after is not None:
            after(feed, self, result)
        return result

    monkeypatch.setattr(cls, name, wrapper)


def wait(event: threading.Event | threading.Barrier, what: str) -> int | None:
    """Wait for an event (or a barrier) and fail loudly instead of hanging."""

    if isinstance(event, threading.Barrier):
        return event.wait(WAIT_SECONDS)
    if not event.wait(WAIT_SECONDS):
        raise TimeoutError(f"QA harness: timed out waiting for {what}")
    return None


@dataclass
class Execution:
    feed: str
    thread: str
    started: float
    finished: float = 0.0
    ok: bool = False
    result: Any = None


@dataclass
class ExecutionRecorder:
    """Records every strategy execute(): feed, thread, start/end time, outcome."""

    executions: list[Execution] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)
    active: int = 0
    max_active: int = 0

    def install(self, monkeypatch: pytest.MonkeyPatch) -> ExecutionRecorder:
        for cls in (FullLoadStrategy, IncrementalLoadStrategy):
            original = vars(cls)["execute"]

            def wrapper(strategy: Any, _original: Callable[..., Any] = original) -> Any:
                record = Execution(
                    feed=feed_of(strategy),
                    thread=threading.current_thread().name,
                    started=time.monotonic(),
                )
                with self.lock:
                    self.executions.append(record)
                    self.active += 1
                    self.max_active = max(self.max_active, self.active)
                try:
                    record.result = _original(strategy)
                    record.ok = True
                    return record.result
                finally:
                    record.finished = time.monotonic()
                    with self.lock:
                        self.active -= 1

            monkeypatch.setattr(cls, "execute", wrapper)
        return self

    def feeds(self) -> list[str]:
        return [execution.feed for execution in self.executions]

    def by_feed(self) -> dict[str, list[Execution]]:
        grouped: dict[str, list[Execution]] = defaultdict(list)
        for execution in self.executions:
            grouped[execution.feed].append(execution)
        return grouped

    def clear(self) -> None:
        with self.lock:
            self.executions.clear()
            self.active = 0
            self.max_active = 0


# ------------------------------------------------------------------------------ oracle


def expected_row_hash(row: dict[str, Any], columns: Iterable[str]) -> str:
    """docs/load-types.md "Metadata columns": SHA-256 of the business columns in sorted
    column-name order, serialized with to_json (which leaves null fields out).

    Independent re-implementation for INT/STRING columns with ASCII values only.
    """

    document = {name: row[name] for name in sorted(columns) if row[name] is not None}
    text = json.dumps(document, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def table_exists(spark: SparkSession, table: str) -> bool:
    database, name = table.split(".")
    return spark.catalog.tableExists(name, database)


def history(spark: SparkSession, table: str) -> list[tuple[int, str]]:
    """(version, operation) of every commit except the change-free lease commits.

    Lease commits (C30 design guarantee 9) are checked to change nothing by
    ``change_free_lease_versions`` and then left out, so "one data commit per load"
    and "an unchanged re-run writes nothing" keep meaning rows and files.
    """

    lease = change_free_lease_versions(spark, table)
    return sorted(
        (int(r["version"]), str(r["operation"]))
        for r in spark.sql(f"DESCRIBE HISTORY {table}").select("version", "operation").collect()
        if int(r["version"]) not in lease
    )


def operations_after(spark: SparkSession, table: str, version: int) -> list[str]:
    """Operations of the commits after ``version`` (-1: every commit)."""

    if not table_exists(spark, table):
        return []
    return [operation for v, operation in history(spark, table) if v > version]


def data_commits(operations: Iterable[str]) -> list[str]:
    return [operation for operation in operations if operation in DATA_OPERATIONS]


def target_version(spark: SparkSession, table: str) -> int:
    return latest_version(spark, table) if table_exists(spark, table) else -1


def check_copy_target(
    spark: SparkSession,
    target: str,
    source: str,
    version: int,
    columns: Sequence[str],
    load_type: str,
    *,
    label: str = "",
) -> list[dict[str, Any]]:
    """Target business rows == source snapshot at ``version`` (FULL_LOAD and
    INCREMENTAL_CDC contract; also APPEND_LOAD on an append-only source), every row's
    hash recomputed independently, and the progress properties.
    """

    expected = snapshot(spark, source, version)
    actual = table_rows(spark, target)
    assert_same_rows(expected, actual, columns, label=f"{label} {target} vs {source}@{version}")
    for row in actual:
        assert row["__x_row_hash"] == expected_row_hash(row, columns), (label, row)
        assert row["__x_load_type"] == load_type, (label, row)
    assert table_property(spark, target, "handuflow.sourceVersion") == str(version), label
    assert table_property(spark, target, "handuflow.loadType") == load_type, label
    return actual


def keyed_states(rows: Iterable[dict[str, Any]], key: Sequence[str], columns: Sequence[str]):
    """key -> business tuple; asserts the key is unique."""

    state: dict[tuple[Any, ...], tuple[Any, ...]] = {}
    for row in rows:
        k = row_key(row, key)
        assert k not in state, f"oracle: duplicate key {k}"
        state[k] = row_key(row, columns)
    return state


def scd2_expected_history(
    states: Sequence[dict[tuple[Any, ...], tuple[Any, ...]]],
) -> dict[tuple[Any, ...], list[tuple[tuple[Any, ...], bool, bool]]]:
    """Expected SCD_TYPE_2 versions per key from the source state at each load's V.

    docs/load-types.md "SCD_TYPE_2": a new current version when the key has no current
    row or its values changed; the current row is closed when the values change
    (is_deleted false) or the key is deleted (is_deleted true); "History has one
    version per key per load". Each entry: (business tuple, is_current, is_deleted).
    """

    expected: dict[tuple[Any, ...], list[tuple[tuple[Any, ...], bool, bool]]] = {}
    keys = {k for state in states for k in state}
    for k in keys:
        versions: list[tuple[tuple[Any, ...], bool, bool]] = []
        previous: tuple[Any, ...] | None = None
        for state in states:
            current = state.get(k)
            if current == previous:
                continue
            if previous is not None:
                values, _, _ = versions[-1]
                versions[-1] = (values, False, current is None)
            if current is not None:
                versions.append((current, True, False))
            previous = current
        expected[k] = versions
    return expected


def scd2_actual_history(
    rows: Iterable[dict[str, Any]], key: Sequence[str], columns: Sequence[str]
) -> dict[tuple[Any, ...], list[tuple[tuple[Any, ...], bool, bool]]]:
    grouped: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[row_key(row, key)].append(row)
    return {
        k: [
            (row_key(r, columns), bool(r["__x_is_current"]), bool(r["__x_is_deleted"]))
            for r in sorted(versions, key=lambda r: r["__x_valid_from"])
        ]
        for k, versions in grouped.items()
    }


# ------------------------------------------------------------------------------ sources


SCHEMA = "id INT, name STRING, amount INT"
COLUMNS = ("id", "name", "amount")
KEY = ("id",)


@dataclass
class Source:
    """A CDF-enabled source table driven by seeded random changes.

    The model only decides WHICH statements to run; the expected target content is
    always read back from the source with time travel.
    """

    world: World
    name: str
    rng: random.Random
    append_only: bool = False
    next_id: int = 1
    live: set[int] = field(default_factory=set)

    @property
    def table(self) -> str:
        return self.world.src(self.name)

    def create(self, rows: int = 8, *, change_feed: bool = True) -> Source:
        self.world.create_source(SCHEMA, (), name=self.name, change_feed=change_feed)
        self.insert(rows)
        return self

    def insert(self, count: int) -> None:
        batch = []
        for _ in range(count):
            i = self.next_id
            self.next_id += 1
            batch.append((i, f"{self.name}_{i}", self.rng.randint(0, 999)))
            self.live.add(i)
        self.world.insert(SCHEMA, batch, name=self.name)

    def mutate(self) -> None:
        """One trial's changes: several commits (inserts; updates/deletes unless
        append-only)."""

        self.insert(self.rng.randint(1, 3))
        if self.append_only:
            self.insert(self.rng.randint(1, 2))
            return
        live = sorted(self.live)
        for i in self.rng.sample(live, k=min(2, len(live))):
            value = self.rng.randint(1000, 1999)
            self.world.sql(f"UPDATE {self.table} SET amount = {value} WHERE id = {i}")
        live = sorted(self.live)
        if len(live) > 3:
            gone = self.rng.choice(live)
            self.world.sql(f"DELETE FROM {self.table} WHERE id = {gone}")
            self.live.discard(gone)
        self.insert(1)

    def version(self) -> int:
        return latest_version(self.world.spark, self.table)


def enforce_schema(fields: Sequence[tuple[str, str]]) -> dict[str, Any]:
    return {
        "type": "struct",
        "fields": [
            {"name": name, "type": kind, "nullable": True, "metadata": {}} for name, kind in fields
        ],
    }


BUSINESS_SCHEMA = enforce_schema([("id", "integer"), ("name", "string"), ("amount", "integer")])


def log_files(project: Project) -> list[Path]:
    return sorted(project.root.glob("logs/**/*.log*"))


def read_logs(project: Project) -> str:
    return "\n".join(p.read_text(encoding="utf-8") for p in log_files(project))


def handler_summary(name: str) -> list[str]:
    return [type(handler).__name__ for handler in logging.getLogger(name).handlers]
