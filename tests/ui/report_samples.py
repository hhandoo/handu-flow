"""Made-up load reports for checking the page: python tests/ui/report_samples.py <folder>

They use the real renderer and the real shape of the data (tests/unit/test_reporting.py
compares it with the report of a real recorder), but no Spark.
"""

from __future__ import annotations

import random
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from handuflow.reporting.compatibility import COMPONENTS, NOT_VERIFIED
from handuflow.reporting.feeds import _waves
from handuflow.reporting.recorder import STAGES, _totals
from handuflow.reporting.writer import render_html

LOAD_TYPES = ("FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2")
AREAS = ("sales", "finance", "crm", "stock", "web", "hr")
THINGS = ("orders", "customers", "invoices", "events", "products", "payments")
CHECKS = ("null_check", "duplicate_check", "range_check", "custom_check")
HOSTILE = "[HF-LOAD-012] <img src=x onerror=alert(1)></script><script>alert(2)</script> {{data}}"


def _parents(shape: str, number: int, count: int, pick: random.Random) -> list[int]:
    if shape == "series":
        return [number - 1] if number else []
    if shape == "parallel" or number <= count // 4:
        return []
    half = number // 2
    choices = pick.choice([0, 1, 1, 2, 3])
    return sorted({pick.randrange(max(0, half - 20), half + 1) for _ in range(choices)})


def sample(count: int, shape: str, *, fails: bool = False) -> dict[str, Any]:
    """A report of ``count`` feeds; with ``fails`` a feed of a middle wave fails."""

    pick = random.Random(1)  # noqa: S311
    start = datetime(2026, 12, 25, 2).astimezone()
    feeds: list[dict[str, Any]] = []
    for number in range(count):
        parents = [feeds[index] for index in _parents(shape, number, count, pick)]
        area = pick.choice(AREAS)
        name = f"{area}_{pick.choice(THINGS)}_{number:03d}"
        piped = parents[0] if parents and pick.random() < 0.6 else None
        table = piped["target"]["table"] if piped else f"raw.{area}.{name}"
        checks = [
            {
                "group": f"{name}_keys", "description": "ids are present and unique",
                "run_type": run_type, "column": "id", "name": check, "threshold": None,
                "range": [], "sql": None, "status": "passed", "rows_checked": 120000,
                "rows_failed": 0, "failed_percent": 0.0, "allowed_percent": 0.0,
                "table_version": 3,
            }
            for run_type in ("PRE_LOAD", "POST_LOAD")
            for check in pick.sample(CHECKS, pick.randrange(3))
        ]  # fmt: skip
        feeds.append(
            {
                "key": f"f{number}", "id": name, "file": f"feed_configuration/{area}/{name}.yml",
                "pipeline": "nightly", "depends_on": [parent["id"] for parent in parents],
                "load_type": LOAD_TYPES[number % 4],
                "source": {"table": table, "format": "delta"},
                "target": {"table": f"curated.{area}.{name}", "format": "delta"},
                "keys": ["id"], "partition_columns": [], "vacuum_hours": "168",
                "lease_wait_seconds": None,
                "optimize": {"enabled": number % 3 == 0, "zorder_by": ["id"], "where": []},
                "selection_file": None, "schema": [], "checks": checks,
                "data_from": piped["id"] if piped else None,
                "pin": {"kind": "CHAINED" if piped else "PINNED", "version": 4, "reason": None},
            }
        )  # fmt: skip

    waves = _waves({feed["id"]: feed["depends_on"] for feed in feeds})
    last = max(waves.values(), default=0)
    bad_wave = last // 2 if fails else last + 1
    failed: str | None = None
    for feed in feeds:
        feed["wave"] = waves[feed["id"]]
        feed.update(load=None, status="not_run", status_text="Not loaded", cut_off=False)
        if feed["wave"] > bad_wave:
            continue
        begin = start + timedelta(seconds=20 + feed["wave"] * 9 + pick.random())
        seconds = round(pick.uniform(2, 8), 3)
        quiet = pick.random() < 0.25
        merges = feed["load_type"] in ("INCREMENTAL_CDC", "SCD_TYPE_2") and not quiet
        inserted = 0 if quiet else pick.randrange(10, 4_000_000)
        updated = pick.randrange(90_000) if merges else 0
        breaks = feed["wave"] == bad_wave and failed is None
        feed["load"] = {
            "success": not breaks, "data_written": False, "mode": "UNCHANGED" if quiet else "INCREMENTAL",
            "started_at": begin.isoformat(),
            "finished_at": (begin + timedelta(seconds=seconds)).isoformat(),
            "duration_seconds": seconds, "rows_read": inserted + updated,
            "rows_written": inserted + updated, "rows_inserted": inserted,
            "rows_updated": updated, "rows_deleted": pick.randrange(900) if merges else 0,
            "source_version": 12, "target_version": 30, "lease_epoch": 4,
            "lease_waited_seconds": 0.0, "lease_taken_over_from": None,
            "error_code": "HF-LOAD-012" if breaks else None, "error": HOSTILE if breaks else None,
        }  # fmt: skip
        if breaks:
            failed = feed["id"]
            feed.update(status="failed", status_text="Load failed")
        elif quiet:
            feed.update(status="unchanged", status_text="Nothing new")
        else:
            feed.update(status="loaded", status_text="Loaded")

    stages, at = [], start
    for name, title in STAGES:
        seconds = 9.0 * (min(bad_wave, last) + 1) if name == "LOAD" else 5.0
        ran = not (fails and name == "POST_LOAD_CHECKS")
        stages.append(
            {
                "name": name, "title": title,
                "status": "not_run" if not ran else "failed" if fails and name == "LOAD" else "completed",
                "started_at": at.isoformat() if ran else None,
                "finished_at": (at + timedelta(seconds=seconds)).isoformat() if ran else None,
                "duration_seconds": seconds if ran else None,
            }
        )  # fmt: skip
        at += timedelta(seconds=seconds if ran else 0)
    reason = f"[HF-DISPATCH-002] Wave {bad_wave} failed: {failed}" if fails else None
    return {
        "schema_version": 1,
        "run": {
            "id": "3f0c9b1e-6a52-4f0e-9d53-0a4c1f1f7a10", "system_name": "CustomerHub",
            "environment": "production", "project": "handuflow_dir",
            "status": "failed" if fails else "succeeded",
            "stage": "LOAD" if fails else "COMPLETED", "reason": reason, "error_code": None,
            "restore_point_id": None if fails else "HFRP-3f2b8c1e-9d4a-4c2e-8f1a-2b7c9e0d4a61",
            "started_at": start.isoformat(), "finished_at": at.isoformat(),
            "duration_seconds": (at - start).total_seconds(),
        },
        "totals": _totals(feeds),
        "stages": stages,
        "validation": [{"rule": "enforce_feed_specs", "passed": True, "message": "Valid."}],
        "feeds": feeds,
        "settings": {
            "staging": {"namespace": "spark_catalog.staging", "table_name": "t_stg__…__s", "format": "delta"},
            "lease": {"enabled": True, "duration_seconds": 900, "wait_seconds": 0},
            "log_file": "logs/2026/12/25/hf_log.log", "log_retention_days": 10,
        },
        "system": {
            "handuflow_version": "0.0.0", "operating_system": "Linux",
            "components": [
                {
                    "name": part.name, "purpose": part.purpose, "installed": part.tested,
                    "accepted": part.accepted, "tested": part.tested,
                    "status": part.status(part.tested),
                }
                for part in COMPONENTS
            ],
            "not_verified": list(NOT_VERIFIED),
            "session": [{"name": "Spark master", "value": "local[16]"}],
        },
    }  # fmt: skip


def oddities() -> dict[str, Any]:
    """Two feeds with one identifier, a very long name, tiny percentages, cut-off feeds."""

    report = sample(7, "mixed")
    feeds = report["feeds"]
    feeds[0]["id"] = feeds[1]["id"] = "twice"
    feeds[2]["id"] = "sales_europe_customer_order_line_items_daily_snapshot_of_the_warehouse_v2"
    feeds[3].update(
        load=None, cut_off=True, status="failed", status_text="Interrupted, result unknown"
    )
    feeds[4].update(status="failed", status_text="Loaded, maintenance failed")
    feeds[4]["load"].update(success=False, data_written=True, error="OPTIMIZE failed")
    for feed in feeds:
        for check in feed["checks"]:
            check.update(rows_checked=50_000_000, rows_failed=20, failed_percent=0.00004)
    report["totals"] = _totals(feeds)
    return report  # fmt: skip


SAMPLES = {
    "odd": oddities,
    "mixed300": lambda: sample(300, "mixed", fails=True),
    "series120": lambda: sample(120, "series"),
    "parallel400": lambda: sample(400, "parallel"),
    "small": lambda: sample(7, "mixed"),
    "empty": lambda: sample(0, "mixed"),
}

if __name__ == "__main__":
    folder = Path(sys.argv[1])
    folder.mkdir(parents=True, exist_ok=True)
    for title, build in SAMPLES.items():
        (folder / f"{title}.html").write_text(render_html(build()), encoding="utf-8")
