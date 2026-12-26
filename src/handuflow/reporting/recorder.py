"""Collect what happened in one run, for its load report.

The orchestrator notes facts as they happen. Everything that could fail (reading the feed
files again, asking Spark for its version) waits until ``build``, which ``write_report``
calls after the leases were released, inside its own error handling.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any

from ..data_flow_manager.dataclass.feed_load_result import FeedLoadResult
from ..data_flow_manager.load_dispatcher import LoadDispatcher
from ..data_quality import DataQualityManager
from ..data_quality.dataclass.result import CheckResult
from ..dataclasses.run_snapshot import RunSnapshot
from ..platform.configurator.dataclasses.context import ConfigurationContext
from ..platform.exceptions import HanduflowError, LoadErrors
from ..platform.logging import StorageFileHandler, StorageRotatingFileHandler
from ..platform.validation import ValidationResult
from .feeds import read_feeds, shorten
from .system_info import system_information

if TYPE_CHECKING:
    from ..orchestrator.run_result import RunResult

SCHEMA_VERSION = 1

_AFTER_THE_COMMIT = {
    LoadErrors.OPTIMIZE_FAILED.code,
    LoadErrors.VACUUM_FAILED.code,
    LoadErrors.PARTITIONING_FAILED.code,
}

STAGES = (
    ("VALIDATION", "Validate"),
    ("LOAD_LEASE", "Reserve targets"),
    ("RESTORE_HOLD", "Restore hold"),
    ("PRE_LOAD_CHECKS", "Pre-load checks"),
    ("LOAD", "Load"),
    ("POST_LOAD_CHECKS", "Post-load checks"),
)


@dataclass(slots=True)
class _Stage:
    started_at: datetime
    finished_at: datetime | None = None


@dataclass(slots=True)
class RunRecorder:
    context: ConfigurationContext
    handuflow_version: str
    started_at: datetime = field(default_factory=datetime.now)
    validation: list[ValidationResult] = field(default_factory=list)
    snapshot: RunSnapshot | None = None
    managers: dict[str, DataQualityManager] = field(default_factory=dict)
    loads: dict[str, FeedLoadResult] = field(default_factory=dict)
    cut_off: set[str] = field(default_factory=set)
    _clock: float = field(default_factory=time.monotonic)
    _stages: dict[str, _Stage] = field(default_factory=dict)

    @contextmanager
    def stage(self, name: str) -> Iterator[None]:
        """Time one stage of the run."""

        stage = self._stages[name] = _Stage(datetime.now())
        try:
            yield
        finally:
            stage.finished_at = datetime.now()

    def record_loads(self, dispatcher: LoadDispatcher | None) -> None:
        """Note the results of the feeds that ran, and which ones were still running."""

        if dispatcher is not None:
            self.loads.update(dispatcher.finished)
            self.cut_off = dispatcher.started - set(dispatcher.finished)

    # -------------------------------------------------------------- report

    def build(self, result: RunResult | None, error: BaseException | None) -> dict[str, Any]:
        """Return the report as plain data (the content of load_report.json)."""

        spark = self.context.spark_config.spark
        try:
            catalog = str(spark.catalog.currentCatalog())
        except Exception:  # noqa: BLE001 - only used to recognise the same table twice
            catalog = "spark_catalog"
        feeds = read_feeds(self.context, catalog)
        for feed in feeds:
            self._add_outcome(feed)
        run = self._run(result, error)
        return {
            "schema_version": SCHEMA_VERSION,
            "run": run,
            "totals": _totals(feeds),
            "stages": self._stage_list(run["status"] == "succeeded"),
            "validation": [
                {
                    "rule": rule.validation_name,
                    "passed": rule.passed,
                    "message": shorten(str(rule.message)),
                }
                for rule in self.validation
            ],
            "feeds": feeds,
            "settings": self._settings(),
            "system": system_information(spark, self.handuflow_version),
        }

    def _run(self, result: RunResult | None, error: BaseException | None) -> dict[str, Any]:
        if result is not None:
            status = "succeeded" if result.success else "stopped"
            restore_point = result.restore_point_id
            stage, reason, code = str(result.stage), result.reason, result.error_code
        else:
            status = "failed" if isinstance(error, Exception) else "interrupted"
            restore_point = None
            stage = next(reversed(self._stages), STAGES[0][0])
            reason = str(error) or type(error).__name__
            code = error.code if isinstance(error, HanduflowError) else None
        return {
            "id": self.context.run_id,
            "system_name": self.context.default.system_name,
            "environment": self.context.default.environment,
            "project": self.context.storage_path.uri.rstrip("/").replace("\\", "/").split("/")[-1],
            "status": status,
            "stage": stage,
            "reason": shorten(reason) if reason else None,
            "error_code": code,
            "restore_point_id": restore_point,
            "started_at": _iso(self.started_at),
            "finished_at": _iso(datetime.now()),
            "duration_seconds": round(time.monotonic() - self._clock, 3),
        }

    def _stage_list(self, succeeded: bool) -> list[dict[str, Any]]:
        last = next(reversed(self._stages), None)
        stages: list[dict[str, Any]] = []
        for name, title in STAGES:
            stage = self._stages.get(name)
            status = "not_run" if stage is None else "completed"
            if name == last and not succeeded:
                status = "failed"
            started = stage.started_at if stage else None
            finished = stage.finished_at if stage else None
            stages.append(
                {
                    "name": name,
                    "title": title,
                    "status": status,
                    "started_at": _iso(started),
                    "finished_at": _iso(finished),
                    "duration_seconds": _seconds(started, finished),
                }
            )
        return stages

    def _add_outcome(self, feed: dict[str, Any]) -> None:
        self._add_check_results(feed)
        self._add_pin(feed)
        loaded = self.loads.get(feed["id"])
        feed["load"] = load = _load(loaded) if loaded is not None else None
        feed["cut_off"] = feed["id"] in self.cut_off
        statuses = {
            run_type: {c["status"] for c in feed["checks"] if c["run_type"] == run_type}
            for run_type in ("PRE_LOAD", "POST_LOAD")
        }
        bad = {"failed", "error"}
        if feed["cut_off"]:
            feed["status"], feed["status_text"] = "failed", "Interrupted, result unknown"
        elif load is not None and load["data_written"] and not load["success"]:
            after = (
                "maintenance failed" if load["error_code"] in _AFTER_THE_COMMIT else "lease lost"
            )
            feed["status"], feed["status_text"] = "failed", f"Loaded, {after}"
        elif loaded is not None and not loaded.success:
            feed["status"], feed["status_text"] = "failed", "Load failed"
        elif loaded is not None and statuses["POST_LOAD"] & bad:
            nothing_new = loaded.result.load_mode == "UNCHANGED"
            what = "Nothing new" if nothing_new else "Loaded"
            feed["status"], feed["status_text"] = "failed", f"{what}, check failed"
        elif loaded is not None and loaded.result.load_mode == "UNCHANGED":
            feed["status"], feed["status_text"] = "unchanged", "Nothing new"
        elif loaded is not None:
            feed["status"], feed["status_text"] = "loaded", "Loaded"
        elif statuses["PRE_LOAD"] & bad:
            feed["status"], feed["status_text"] = "failed", "Check failed, not loaded"
        else:
            feed["status"], feed["status_text"] = "not_run", "Not loaded"

    def _add_check_results(self, feed: dict[str, Any]) -> None:
        for run_type, manager in self.managers.items():
            results = [r for r in manager.finished.values() if r.feed_identifier == feed["id"]]
            stopped = [*manager.could_not_run, manager.stopped_at]
            for check in feed["checks"]:
                if check["run_type"] != run_type:
                    continue
                place = (feed["id"], check["group"], check["name"])
                found = next(
                    (
                        r
                        for r in results
                        if (r.check_group_identifier, r.check_name)
                        == (check["group"], check["name"])
                    ),
                    None,
                )
                if found is not None:
                    results.remove(found)
                    check.update(_check(found))
                elif place in stopped or (*place[:2], None) in stopped:
                    check["status"] = "error"
                    stopped = [s for s in stopped if s not in (place, (*place[:2], None))]

    def _add_pin(self, feed: dict[str, Any]) -> None:
        # The checks may have pinned a source again and then raised.
        checked = self.managers.get("PRE_LOAD")
        snapshot = (checked.run_snapshot if checked is not None else None) or self.snapshot
        source = snapshot.feed(feed["id"]) if snapshot is not None else None
        pin = snapshot.check_pin(feed["id"]) if snapshot is not None else None
        feed["pin"] = None
        if source is None or pin is None:
            return
        feed["pin"] = {
            "kind": str(source.kind),
            "version": pin.version,
            "reason": str(pin.unpinned_reason) if pin.unpinned_reason else None,
        }
        # What the run itself resolved, instead of a comparison of names.
        feed["data_from"] = source.upstream_feed

    def _settings(self) -> dict[str, Any]:
        context = self.context
        staging, lease = context.staging_layer, context.load_lease
        root = context.storage_path.uri.rstrip("/") + "/"
        log = next(
            (
                handler.path.uri.removeprefix(root)
                for handler in context.logging.logger.handlers
                if isinstance(handler, StorageFileHandler | StorageRotatingFileHandler)
            ),
            None,
        )
        return {
            "staging": {
                "namespace": ".".join(p for p in (staging.catalog, *staging.namespace) if p),
                "table_name": f"{staging.table_prefix}…{staging.table_suffix}",
                "format": "delta",  # whatever the setting says
            },
            "lease": {
                "enabled": lease.enabled,
                "duration_seconds": lease.duration_seconds,
                "wait_seconds": lease.wait_seconds,
            },
            "log_file": log,
            "log_retention_days": context.logging.log_retention_days,
        }


def _load(loaded: FeedLoadResult) -> dict[str, Any]:
    result = loaded.result
    error = loaded.error
    message = result.error_message or (str(error) if error else None)
    cause = error.cause if isinstance(error, HanduflowError) else None
    if message and cause is not None and str(cause) not in message:
        message = f"{message}\nCause: {cause}"
    code = error.code if isinstance(error, HanduflowError) else None
    return {
        "success": result.success,
        # A failed load can have committed its data: when the maintenance after it fails, or
        # when it lost its lease.
        "data_written": result.load_mode != "UNCHANGED"
        if result.success
        else code in _AFTER_THE_COMMIT or _context(error).get("data_committed") is True,
        "mode": result.load_mode,
        "started_at": _iso(result.started_at),
        "finished_at": _iso(result.completed_at),
        "duration_seconds": _seconds(result.started_at, result.completed_at),
        "rows_read": result.records_read,
        "rows_written": result.records_written,
        "rows_inserted": result.records_inserted,
        "rows_updated": result.records_updated,
        "rows_deleted": result.records_deleted,
        "source_version": None if result.source_version == -1 else result.source_version,
        "target_version": result.target_version,
        "lease_epoch": result.lease_epoch,
        "lease_waited_seconds": result.lease_waited_seconds,
        "lease_taken_over_from": result.lease_taken_over_from,
        "error_code": code,
        "error": shorten(message) if message and not result.success else None,
    }


def _context(error: BaseException | None) -> dict[str, Any]:
    return error.context if isinstance(error, HanduflowError) else {}


def _check(result: CheckResult) -> dict[str, Any]:
    return {
        "status": "passed" if result.is_passed else "failed",
        "rows_checked": result.total_rows,
        "rows_failed": result.failed_rows,
        "failed_percent": float(result.fail_pct),
        "allowed_percent": float(result.threshold_pct),
        "table_version": result.table_version,
    }


def _totals(feeds: list[dict[str, Any]]) -> dict[str, int]:
    statuses = [feed["status"] for feed in feeds]
    checks = [check["status"] for feed in feeds for check in feed["checks"]]
    loads = [feed["load"] for feed in feeds if feed["load"] is not None and feed["load"]["success"]]
    return {
        "feeds": len(feeds),
        **{f"feeds_{s}": statuses.count(s) for s in ("loaded", "unchanged", "failed", "not_run")},
        **{f"checks_{s}": checks.count(s) for s in ("passed", "failed", "error", "not_run")},
        "rows_read": sum(load["rows_read"] for load in loads),
        "rows_written": sum(load["rows_written"] for load in loads),
        "rows_deleted": sum(load["rows_deleted"] for load in loads),
    }


def _iso(moment: datetime | None) -> str | None:
    """Local times get their UTC offset, so a report reads the same anywhere."""

    return None if moment is None else moment.astimezone().isoformat(timespec="milliseconds")


def _seconds(start: datetime | None, end: datetime | None) -> float | None:
    if start is None or end is None:
        return None
    # With their UTC offsets: the clock of a local time jumps twice a year.
    return round(max((end.astimezone() - start.astimezone()).total_seconds(), 0.0), 3)
