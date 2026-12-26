"""Every stage reads the project through the configured StorageProvider (C12).

Contract:
- API_REFERENCE.md, Storage: "StorageManager, StoragePath and StorageProvider give file
  access independent of the backing store."; SystemConfigurator.set_storage_provider
  "Override the storage provider used to read configuration and write logs."
- ARCHITECTURE.md, Extension points: "Storage providers: implement StorageProvider
  (platform/storage/base.py)."
- StorageProvider docstring: "The rest of handu-flow interacts only with this contract
  and never with a concrete implementation."

The project lives behind ``RemappingProvider`` (URIs ``hfqa-store://...`` that are not
local paths), as it would on an object store.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

from hf_qa_helpers import assert_same_rows, close_logger, latest_version, snapshot, table_rows
from hf_qa_validation_provider import RemappingProvider
from hf_qa_validation_support import Names, good_feed
from pyspark.sql import SparkSession

from handuflow.data_flow_manager.load_manager import LoadManager
from handuflow.data_quality.manager import DataQualityManager
from handuflow.orchestrator.orchestrator import Orchestrator
from handuflow.platform.configurator import SystemConfigurator
from handuflow.platform.configurator.dataclasses.context import ConfigurationContext
from handuflow.platform.storage import StoragePath
from handuflow.platform.validation import ValidationRunner


def _feed(names: Names) -> dict[str, Any]:
    feed = good_feed(names)
    feed["data_quality_checks"].insert(
        0,
        {
            "check_group_identifier": "good_feed_pre_ids",
            "description": "source ids are present",
            "run_type": "PRE_LOAD",
            "column": "id",
            "checks": [{"name": "null_check"}],
        },
    )
    return feed


def _configure(
    names: Names, tmp_path: Path, spark: SparkSession
) -> tuple[RemappingProvider, ConfigurationContext, str]:
    real_root = tmp_path / "store"
    project = names.project(real_root / "project")
    project.add_feed("sales/good_feed.yml", _feed(names))
    project.write()
    scheme_root = f"hfqa-store://{names.tag}"
    provider = RemappingProvider(scheme_root, real_root)
    configurator = SystemConfigurator(f"{scheme_root}/project", spark)
    configurator.set_storage_provider(provider)
    configurator.configure()
    return provider, configurator.get_configuration_context(), project.system_name


def _capture(fn: Callable[[], Any]) -> tuple[Any, BaseException | None]:
    try:
        return fn(), None
    except Exception as exc:  # noqa: BLE001 - asserted by the caller
        return None, exc


def test_validation_and_loads_read_through_the_provider(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Control for C12: validation and LoadManager work with a non-local provider.

    API_REFERENCE.md Storage / ARCHITECTURE.md extension points (above). Expected and
    observed: every validation passes, LoadManager loads the target equal to the pinned
    source snapshot, and the feed file was read through the provider.
    """
    provider, context, system_name = _configure(names, tmp_path, val_spark)
    version = latest_version(val_spark, f"{names.source_db}.src")

    results = ValidationRunner(context).run()
    LoadManager(config_context=context).dispatch_load()
    close_logger(system_name)

    assert all(r.passed for r in results), [r for r in results if not r.passed]
    assert any(uri.endswith("/sales/good_feed.yml") for uri in provider.reads)
    assert_same_rows(
        snapshot(val_spark, f"{names.source_db}.src", version),
        table_rows(val_spark, f"{names.target_db}.good_tgt"),
        ["id", "name"],
    )


def test_data_quality_manager_reads_feeds_through_the_provider(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Regression for QA defect C12 (fixed): DataQualityManager reads feed YAML with builtin open().

    API_REFERENCE.md: StorageProvider gives "file access independent of the backing
    store"; DataQualityManager(context).run("PRE_LOAD") "Runs every check group of the
    given run_type [...] and returns one result per check". Expected: one passing
    null_check result on the source column id, with the counts of an independent oracle
    (Python over the pinned source snapshot: 0 NULL ids out of all rows). Observed: the
    manager calls open() on the provider URI and raises HF-DATA-QUALITY-001.
    """
    provider, context, system_name = _configure(names, tmp_path, val_spark)
    rows = snapshot(
        val_spark, f"{names.source_db}.src", latest_version(val_spark, f"{names.source_db}.src")
    )
    expected_failed = sum(1 for r in rows if r["id"] is None)

    results, error = _capture(lambda: DataQualityManager(context).run("PRE_LOAD"))
    close_logger(system_name)

    assert error is None, (
        f"DataQualityManager.run raised {error!r} (code {getattr(error, 'code', None)})"
    )
    assert [(r.check_group_identifier, r.check_name) for r in results] == [
        ("good_feed_pre_ids", "null_check")
    ]
    assert results[0].failed_rows == expected_failed
    assert results[0].total_rows == len(rows)
    assert results[0].is_passed is (expected_failed == 0)


def test_the_orchestrator_runs_a_project_behind_a_storage_provider(
    names: Names, tmp_path: Path, spark: SparkSession
) -> None:
    """Orchestrator always read local files, so only the parts could use a provider."""

    real_root = tmp_path / "store"
    project = names.project(real_root / "project")
    project.add_feed("sales/good_feed.yml", _feed(names))
    project.write()
    provider = RemappingProvider(f"hfqa-store://{names.tag}", real_root)
    folder = f"hfqa-store://{names.tag}/project"
    try:
        result = Orchestrator(spark, folder, storage_provider=provider).run()
    finally:
        close_logger(project.system_name)
    assert result.success, result
    assert result.report_path is not None and result.report_path.startswith(folder)
    assert provider.exists(StoragePath(result.report_path))
    assert any(uri.endswith("good_feed.yml") for uri in provider.reads)
    feed = _feed(names)
    target = f"{'.'.join(feed['target']['namespace'])}.{feed['target']['name']}"
    assert spark.table(target).count() > 0
