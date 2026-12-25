"""The load report of real runs on real Delta tables."""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml
from pyspark.sql import SparkSession

from handuflow import Orchestrator
from handuflow.orchestrator.run_result import RunStage
from handuflow.reporting import writer

BUSINESS = {
    "type": "struct",
    "fields": [
        {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
        {"name": "name", "type": "string", "nullable": True, "metadata": {}},
    ],
}


class Project:
    def __init__(self, spark: SparkSession, root: Path) -> None:
        self.spark, self.root = spark, root
        self.name = f"HFReport{uuid.uuid4().hex[:10]}"
        self.db = f"report_{uuid.uuid4().hex[:10]}"
        self.report_path: str | None = None
        spark.sql(f"CREATE DATABASE {self.db}")
        (root / "feed_configuration").mkdir(parents=True)
        self.config("")

    def config(self, extra: str) -> None:
        (self.root / "config.ini").write_text(
            f"[DEFAULT]\nsystem_name={self.name}\nenvironment=qa\n"
            f"[STAGING_LAYER]\ncatalog=spark_catalog\nnamespace_comma_separated={self.db}\n"
            "table_prefix=t_\ntable_suffix=_s\nformat=delta\n"
            "[LOGGING]\ntype=standard\nlog_directory_name=logs\nlog_file_name=hf\n"
            f"default_log_level=20\n{extra}",
            encoding="utf-8",
        )

    def source(self, table: str, rows: str) -> None:
        self.spark.sql(
            f"CREATE TABLE {self.db}.{table} (id INT, name STRING) USING delta "
            "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        self.spark.sql(f"INSERT INTO {self.db}.{table} VALUES {rows}")

    def feed(
        self, name: str, load_type: str, source: str, *,
        depends_on: list[str] | None = None, bad_check: str | None = None,
    ) -> None:  # fmt: skip
        checks = [
            {
                "check_group_identifier": f"{name}_{run_type}", "description": "ids", "run_type": run_type,
                "column": "name" if bad_check == run_type else "id",
                "checks": [{"name": "null_check"}],
            }
            for run_type in ("PRE_LOAD", "POST_LOAD")
            # The source of a dependent feed does not exist before the first run.
            if run_type == "POST_LOAD" or not depends_on
        ]  # fmt: skip
        meta: dict[str, Any] = {"unique_identifier": name, "vacuum_hours": 168}
        if depends_on:
            meta["depends_on"] = depends_on
        table = {"catalog": None, "namespace": [self.db], "format": "delta"}
        document = {
            "feed_meta": meta,
            "load_details": {"type": load_type},
            "source": {**table, "name": source},
            "target": {**table, "name": f"{name}_t"},
            "feed_specs": {
                "primary_key": "id",
                # The target of another feed also holds handu-flow's own columns.
                **({"enforce_schema": BUSINESS} if depends_on else {}),
            },
            "data_quality_checks": checks,
        }
        (self.root / "feed_configuration" / f"{name}.yml").write_text(
            yaml.safe_dump(document), encoding="utf-8"
        )

    def run(self) -> Any:
        orchestrator = Orchestrator(self.spark, str(self.root))
        try:
            return orchestrator.run()
        finally:
            self.report_path = orchestrator.report_path
            self.close()

    def close(self) -> None:
        logger = logging.getLogger(self.name)
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()

    def report(self) -> dict[str, Any]:
        assert self.report_path is not None
        assert Path(self.report_path).stat().st_size > 10_000
        data = Path(self.report_path).with_suffix(".json").read_text(encoding="utf-8")
        return json.loads(data)

    def feeds(self) -> dict[str, Any]:
        return {feed["id"]: feed for feed in self.report()["feeds"]}

    def count(self, table: str) -> int:
        return self.spark.table(f"{self.db}.{table}").count()


@pytest.fixture
def project(spark: SparkSession, tmp_path: Path) -> Iterator[Project]:
    made = Project(spark, tmp_path / "hf")
    yield made
    made.close()
    spark.sql(f"DROP DATABASE IF EXISTS {made.db} CASCADE")


def test_two_runs_report_what_really_changed(project: Project) -> None:
    project.source("raw", "(1, 'a'), (2, 'b'), (3, 'c')")
    project.feed("first", "INCREMENTAL_CDC", "raw")
    project.feed("second", "FULL_LOAD", "first_t", depends_on=["first"])

    result = project.run()
    assert result.success
    assert result.report_path == project.report_path
    report, feeds = project.report(), project.feeds()
    assert report["run"]["id"] == result.run_id
    assert report["run"]["status"] == "succeeded"
    assert feeds["first"]["load"]["rows_inserted"] == 3
    assert feeds["second"]["data_from"] == "first"
    assert [feeds[name]["wave"] for name in ("first", "second")] == [0, 1]
    assert {c["status"] for f in feeds.values() for c in f["checks"]} == {"passed"}
    spark_row = next(c for c in report["system"]["components"] if "PySpark" in c["name"])
    assert spark_row["installed"] == project.spark.version

    db = project.db
    project.spark.sql(f"UPDATE {db}.raw SET name = 'B' WHERE id = 2")
    project.spark.sql(f"DELETE FROM {db}.raw WHERE id = 3")
    project.spark.sql(f"INSERT INTO {db}.raw VALUES (4, 'd')")
    first_page = project.report_path
    # The report folder of the first run must not upset the validation of the second.
    assert project.run().success
    assert project.report_path != first_page
    load = project.feeds()["first"]["load"]
    changed = [load[f"rows_{kind}"] for kind in ("inserted", "updated", "deleted")]
    assert changed == [1, 1, 1]
    assert project.count("first_t") == project.count("second_t") == 3

    assert project.run().success
    assert {f["status"] for f in project.feeds().values()} == {"unchanged"}


def test_a_failed_pre_load_check(project: Project) -> None:
    project.source("raw", "(1, NULL)")
    project.feed("only", "FULL_LOAD", "raw", bad_check="PRE_LOAD")
    result = project.run()
    assert (result.success, result.stage) == (False, RunStage.PRE_LOAD_CHECKS)
    feed = project.feeds()["only"]
    assert feed["status_text"] == "Check failed, not loaded"
    assert feed["checks"][0]["rows_failed"] == 1
    assert feed["load"] is None


def test_a_failed_post_load_check(project: Project) -> None:
    project.source("raw", "(1, NULL)")
    project.feed("only", "FULL_LOAD", "raw", bad_check="POST_LOAD")
    result = project.run()
    assert (result.success, result.stage) == (False, RunStage.POST_LOAD_CHECKS)
    feed = project.feeds()["only"]
    assert feed["status_text"] == "Loaded, check failed"
    assert feed["load"]["rows_written"] == 1


def test_a_failed_load_still_shows_the_feed_that_loaded(project: Project) -> None:
    project.source("raw", "(1, 'a')")
    project.source("twice", "(1, 'a'), (1, 'b')")
    project.feed("good", "FULL_LOAD", "raw")
    project.feed("bad", "INCREMENTAL_CDC", "twice")
    project.feed("later", "FULL_LOAD", "bad_t", depends_on=["bad"])
    with pytest.raises(Exception) as caught:  # noqa: PT011 - only the report matters here
        project.run()
    report, feeds = project.report(), project.feeds()
    assert report["run"]["status"] == "failed"
    assert report["run"]["error_code"] == getattr(caught.value, "code", None)
    assert {name: feed["status"] for name, feed in feeds.items()} == {
        "good": "loaded",
        "bad": "failed",
        "later": "not_run",
    }
    assert feeds["bad"]["load"]["error"]
    assert project.count("good_t") == 1


def test_a_failed_validation_has_a_report(project: Project) -> None:
    (project.root / "feed_configuration" / "wrong.yml").write_text("a: [", encoding="utf-8")
    result = project.run()
    assert (result.success, result.stage) == (False, RunStage.VALIDATION)
    report = project.report()
    assert any(not rule["passed"] for rule in report["validation"])
    assert len(report["feeds"]) == 1


def test_a_report_that_fails_does_not_change_the_run(
    project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(_report: dict[str, Any]) -> str:
        raise MemoryError("too big")

    monkeypatch.setattr(writer, "render_html", broken)
    project.source("raw", "(1, 'a')")
    project.feed("only", "FULL_LOAD", "raw")
    result = project.run()
    assert result.success
    assert result.report_path is None
    assert project.count("only_t") == 1


def test_no_report_when_it_is_off(project: Project) -> None:
    project.config("[OUTBOUND]\nenabled = no\n")
    project.source("raw", "(1, 'a')")
    project.feed("only", "FULL_LOAD", "raw")
    assert project.run().report_path is None
    assert not (project.root / "outbound").exists()
