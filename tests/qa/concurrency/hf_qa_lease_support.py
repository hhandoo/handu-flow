"""Helpers of the overlapping-run (target lease, C30) QA tests in tests/qa/concurrency.

Black-box: a project is a real directory (config.ini with an optional [LOAD_LEASE]
section, YAML feeds) run with ``Orchestrator.run()``. What a run did is read back from
the Delta tables themselves: rows, table properties and ``DESCRIBE HISTORY`` (operation,
``userMetadata``, ``operationMetrics``) and, where Delta keeps it nowhere else, the
``txn`` actions of the ``_delta_log`` JSON files.

Contract (docs/CONFIGURATION.md "[LOAD_LEASE]", docs/load-types.md "Overlapping runs",
design artifacts/enterprise-qa/designs/C30_LEASE_AND_C18_PINNING_DESIGN.md 3-5):

- the lease lives in the target's Delta log; acquire, renew, release and break are
  change-free commits whose ``userMetadata`` is ``handuflow:lease:{json}``;
- every fenced data commit's ``userMetadata`` is ``handuflow:<run_id>:<uuid>;lease=<n>``;
- HF-LOAD-023 TARGET_LEASE_HELD: another run holds the lease, nothing was written;
  HF-LOAD-024 TARGET_LEASE_LOST: this run's lease expired, was taken over or broken.
"""

from __future__ import annotations

import configparser
import json
import re
import threading
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from hf_qa_concurrency_harness import (
    COLUMNS,
    KEY,
    Outcome,
    error_chain,
    keyed_states,
    scd2_actual_history,
    scd2_expected_history,
    table_exists,
    wait,
)
from hf_qa_helpers import (
    Project,
    assert_same_rows,
    check_scd2_invariants,
    feed_yaml,
    latest_version,
    snapshot,
    table_property,
    table_rows,
)
from pyspark.sql import SparkSession

from handuflow.data_flow_manager.load_strategy.base import LoadStrategy

LEASE_PREFIX = "handuflow:lease:"
CODE = re.compile(r"HF-[A-Z]+(?:-[A-Z]+)*-\d{3}")
CREATE_OPERATIONS = frozenset(
    {"CREATE TABLE AS SELECT", "CREATE OR REPLACE TABLE AS SELECT", "CREATE TABLE"}
)
LOAD_TYPES = ("APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2", "FULL_LOAD")


# ------------------------------------------------------------------------------ project


@dataclass
class LeaseProject(Project):
    """A ``Project`` with an optional [LOAD_LEASE] section in its config.ini.

    ``lease=None`` writes no section (the documented defaults apply).
    """

    lease: dict[str, str] | None = None

    def write(self) -> Path:
        root = super().write()
        if self.lease is not None:
            config = configparser.ConfigParser(interpolation=None)
            config.read(root / "config.ini", encoding="utf-8")
            config["LOAD_LEASE"] = dict(self.lease)
            with open(root / "config.ini", "w", encoding="utf-8") as handle:
                config.write(handle)
        return root


def lease_feed(
    world_source_db: str,
    world_target_db: str,
    load_type: str,
    *,
    feed_id: str = "feed",
    lease_wait_seconds: int | None = None,
) -> dict[str, Any]:
    """One feed s -> t; ``lease_wait_seconds`` goes to feed_meta when given."""

    feed = feed_yaml(feed_id, load_type, (world_source_db, "s"), (world_target_db, "t"))
    if lease_wait_seconds is not None:
        feed["feed_meta"]["lease_wait_seconds"] = lease_wait_seconds
    return feed


# ------------------------------------------------------------------------------ outcomes


def codes(outcome: Outcome) -> set[str]:
    """Every handu-flow error code an outcome carries.

    A run reports a stage failure in its RunResult (reason) and raises a load error; a
    lease failure may come either way, so both are searched: the codes of the raised
    error and its causes (``code`` attribute and text, notes included) and the codes in
    the RunResult's text.
    """

    found: set[str] = set()
    for error in error_chain(outcome.error):
        code = getattr(error, "code", None)
        if isinstance(code, str):
            found.add(code)
        found.update(CODE.findall(str(error)))
        for note in getattr(error, "__notes__", ()) or ():
            found.update(CODE.findall(str(note)))
    if outcome.result is not None:
        found.update(CODE.findall(repr(outcome.result)))
    return found


def outcome_text(outcome: Outcome) -> str:
    return f"result={outcome.result!r} error={outcome.error!r}"


# ------------------------------------------------------------------------------ history


@dataclass(frozen=True)
class Commit:
    version: int
    operation: str
    user_metadata: str | None
    metrics: dict[str, str]

    @property
    def lease(self) -> dict[str, Any] | None:
        """The decoded lease record of a lease commit, else None."""

        if self.user_metadata and self.user_metadata.startswith(LEASE_PREFIX):
            return json.loads(self.user_metadata[len(LEASE_PREFIX) :])
        return None

    @property
    def record(self) -> dict[str, Any]:
        """The lease record of a commit known to be a lease commit."""

        lease = self.lease
        assert lease is not None, f"not a lease commit: {self}"
        return lease


def commits(spark: SparkSession, table: str) -> list[Commit]:
    rows = spark.sql(f"DESCRIBE HISTORY {table}").collect()
    out = [
        Commit(
            version=int(r["version"]),
            operation=str(r["operation"]),
            user_metadata=r["userMetadata"],
            metrics={str(k): str(v) for k, v in (r["operationMetrics"] or {}).items()},
        )
        for r in rows
    ]
    return sorted(out, key=lambda c: c.version)


def lease_commits(spark: SparkSession, table: str) -> list[Commit]:
    return [c for c in commits(spark, table) if c.lease is not None]


def assert_lease_commits_change_nothing(spark: SparkSession, table: str) -> None:
    """Design guarantee 9: lease commits contain no row change and add/remove no file
    (they are ``UPDATE ... WHERE false`` commits on a table that is not append-only).

    The commit that creates a target carries the acquire record too (design 3.4: "the
    creating commit is the acquire"); it is the first load's data commit, so it is not
    a change-free lease commit and is skipped here.
    """

    for commit in lease_commits(spark, table):
        if commit.operation in CREATE_OPERATIONS:
            continue
        metrics = commit.metrics
        for key in ("numAddedFiles", "numRemovedFiles", "numUpdatedRows", "numOutputRows"):
            assert metrics.get(key, "0") == "0", (table, commit)
        for key in ("numAddedChangeFiles", "numCopiedRows", "numDeletedRows"):
            assert metrics.get(key, "0") == "0", (table, commit)


def versions_mentioning(spark: SparkSession, table: str, text: str) -> list[int]:
    return [c.version for c in commits(spark, table) if c.user_metadata and text in c.user_metadata]


def delta_log_txns(spark: SparkSession, table: str) -> list[tuple[int, str, int]]:
    """(commit version, appId, version) of every ``txn`` action in the JSON commits."""

    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    assert detail is not None, table
    location = str(detail["location"])
    log = Path(location.removeprefix("file:")) / "_delta_log"
    found: list[tuple[int, str, int]] = []
    for path in sorted(log.glob("*.json")):
        version = int(path.stem)
        for line in path.read_text(encoding="utf-8").splitlines():
            action = json.loads(line)
            if "txn" in action:
                found.append((version, action["txn"]["appId"], int(action["txn"]["version"])))
    return found


def state(spark: SparkSession, table: str) -> dict[str, Any] | None:
    """Everything a run could change on a table: rows, history and properties."""

    if not table_exists(spark, table):
        return None
    return {
        "version": latest_version(spark, table),
        "history": [(c.version, c.operation, c.user_metadata) for c in commits(spark, table)],
        "rows": sorted(map(repr, table_rows(spark, table))),
        "properties": sorted(
            (r["key"], r["value"]) for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
        ),
    }


# ------------------------------------------------------------------------------ oracle


def check_target(
    spark: SparkSession,
    load_type: str,
    source: str,
    target: str,
    loaded_versions: Sequence[int],
    *,
    label: str,
) -> None:
    """The target equals what the loads of ``loaded_versions`` (in order) must produce.

    The expectation is computed from the source alone, read by time travel:
    - FULL_LOAD, INCREMENTAL_CDC: business rows == source@last;
    - APPEND_LOAD (append-only source): every row ever added, exactly once ==
      source@last as a multiset;
    - SCD_TYPE_2: one version per key per load over the source states at each loaded
      version, current rows == source@last, invariants hold.
    And ``handuflow.sourceVersion`` is the last loaded version (never lower).
    """

    last = loaded_versions[-1]
    rows = table_rows(spark, target)
    if load_type == "SCD_TYPE_2":
        states = [keyed_states(snapshot(spark, source, v), KEY, COLUMNS) for v in loaded_versions]
        assert scd2_actual_history(rows, KEY, COLUMNS) == scd2_expected_history(states), label
        current = [r for r in rows if r["__x_is_current"]]
        assert_same_rows(snapshot(spark, source, last), current, COLUMNS, label=label)
        assert not check_scd2_invariants(rows, list(KEY)), (label, check_scd2_invariants(rows, KEY))
    else:
        assert_same_rows(snapshot(spark, source, last), rows, COLUMNS, label=label)
    assert table_property(spark, target, "handuflow.sourceVersion") == str(last), label


# ------------------------------------------------------------------------------ hooks


@dataclass
class Gate:
    """Pauses the run of one named thread right after it wrote its staging table.

    That point is after the run took its lease and pinned the source version V, and
    before its target commit. ``reached`` is set when the thread arrives, ``proceed``
    lets it continue. ``run_id`` is the paused run's id, read from the strategy.
    """

    thread: str = "R1"
    reached: threading.Event = field(default_factory=threading.Event)
    proceed: threading.Event = field(default_factory=threading.Event)
    run_id: str | None = None

    def install(self, monkeypatch: pytest.MonkeyPatch) -> Gate:
        original = vars(LoadStrategy)["_write_staging"]
        gate = self

        def write_staging(strategy: Any, *args: Any, **kwargs: Any) -> Any:
            staged = original(strategy, *args, **kwargs)
            if threading.current_thread().name == gate.thread and not gate.reached.is_set():
                gate.run_id = strategy.configuration_context.run_id
                gate.reached.set()
                wait(gate.proceed, "the test to resume the paused run")
            return staged

        monkeypatch.setattr(LoadStrategy, "_write_staging", write_staging)
        return self


def record_calls(monkeypatch: pytest.MonkeyPatch, cls: type, name: str) -> Callable[[], list[str]]:
    """Record the thread names that entered ``cls.name``; returns a reader."""

    original = vars(cls)[name]
    entered: list[str] = []
    lock = threading.Lock()

    def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
        with lock:
            entered.append(threading.current_thread().name)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(cls, name, wrapper)

    def read() -> list[str]:
        with lock:
            return list(entered)

    return read


def rows_of_run(rows: Iterable[dict[str, Any]], run_id: str | None) -> list[dict[str, Any]]:
    return [r for r in rows if run_id is not None and r.get("__x_run_id") == run_id]
