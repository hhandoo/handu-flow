"""Shared helpers for the target lease tests (real Spark and Delta)."""

from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from pyspark.sql import SparkSession

from handuflow.data_flow_manager.lease import (
    HEARTBEAT_APP_ID,
    LEASE_APP_ID,
    RECORD_PREFIX,
    TargetLease,
    _now_utc,  # pyright: ignore[reportPrivateUsage]
)
from handuflow.platform.configurator.dataclasses.load_lease import LoadLeaseConfiguration

# Generous for a loaded 4-CPU machine: a commit can take several seconds there.
SETTINGS = LoadLeaseConfiguration(
    duration_seconds=600,
    wait_seconds=0,
    poll_seconds=1,
    skew_allowance_seconds=0,
    history_window=50,
    commit_margin_seconds=60,
    acquire_margin_seconds=30,
)

LEASE_APP_IDS = (LEASE_APP_ID, HEARTBEAT_APP_ID)


@dataclass(slots=True)
class FakeClock:
    """A monotonic clock that only moves when the code under test sleeps (or on ``advance``)."""

    now: float = 1000.0
    sleeps: list[float] = field(default_factory=list)

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += max(seconds, 0.01)

    def advance(self, seconds: float) -> None:
        self.now += seconds


def far_future_wall() -> float:
    """A wall clock far ahead: every record looks older than any lease (rule ii)."""

    return _now_utc() + 10_000_000


def lease(
    spark: SparkSession,
    table: str,
    run_id: str,
    settings: LoadLeaseConfiguration = SETTINGS,
    **kwargs: Any,
) -> TargetLease:
    return TargetLease(spark, table, settings, run_id=run_id, system_name="leasetest", **kwargs)


def table_location(spark: SparkSession, table: str) -> Path:
    location = str(spark.sql(f"DESCRIBE DETAIL {table}").first()["location"])
    return Path(unquote(urlparse(location).path))


def log_actions(spark: SparkSession, table: str) -> dict[int, list[dict[str, Any]]]:
    """Every action per version, read straight from the table's _delta_log JSON files."""

    directory = table_location(spark, table) / "_delta_log"
    actions: dict[int, list[dict[str, Any]]] = {}
    for name in sorted(os.listdir(directory)):
        if name.endswith(".json") and name.split(".")[0].isdigit():
            with open(directory / name, encoding="utf-8") as handle:
                actions[int(name.split(".")[0])] = [
                    json.loads(line) for line in handle if line.strip()
                ]
    return actions


def lease_commits(spark: SparkSession, table: str) -> dict[int, list[dict[str, Any]]]:
    """The commits whose userMetadata is a lease record."""

    out: dict[int, list[dict[str, Any]]] = {}
    for version, actions in log_actions(spark, table).items():
        for action in actions:
            info = action.get("commitInfo")
            if info and str(info.get("userMetadata") or "").startswith(RECORD_PREFIX):
                out[version] = actions
    return out


def txn_tokens(actions: list[dict[str, Any]], app_id: str = LEASE_APP_ID) -> list[int]:
    return [int(a["txn"]["version"]) for a in actions if "txn" in a and a["txn"]["appId"] == app_id]


def record_of(actions: list[dict[str, Any]]) -> dict[str, Any]:
    for action in actions:
        info = action.get("commitInfo")
        if info:
            return json.loads(str(info["userMetadata"])[len(RECORD_PREFIX) :])
    raise AssertionError("no commitInfo")


def latest_version(spark: SparkSession, table: str) -> int:
    return int(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"])


class Gate:
    """Files a Python UDF can see: ``started`` once it runs, then it blocks until ``go``."""

    def __init__(self, directory: Path) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        self.started = directory / "started"
        self.go = directory / "go"

    def wait_started(self, timeout: float = 300) -> None:
        deadline = time.monotonic() + timeout
        while not self.started.exists():
            if time.monotonic() > deadline:
                raise AssertionError("the gated write never started")
            time.sleep(0.2)

    def open(self) -> None:
        self.go.touch()


def gated_udf(gate: Gate) -> Any:
    """A UDF returning its input once ``gate.go`` exists (signals ``gate.started`` first)."""

    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType

    started, go = str(gate.started), str(gate.go)

    def _wait(value: int) -> int:
        import os as _os
        import time as _time

        open(started, "a").close()
        deadline = _time.monotonic() + 300
        while not _os.path.exists(go) and _time.monotonic() < deadline:
            _time.sleep(0.2)
        return value

    return F.udf(_wait, LongType())


class Background:
    """Run a callable in a thread and keep its result or exception."""

    def __init__(self, target: Any) -> None:
        self.result: Any = None
        self.error: BaseException | None = None

        def run() -> None:
            try:
                self.result = target()
            except BaseException as error:  # the test inspects it
                self.error = error

        self.thread = threading.Thread(target=run, daemon=True)
        self.thread.start()

    def join(self, timeout: float = 600) -> None:
        self.thread.join(timeout)
        assert not self.thread.is_alive(), "background write did not finish"
