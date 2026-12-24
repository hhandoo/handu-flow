"""Scale tests: every load type end to end on millions of rows.

They are skipped unless HF_SCALE=1, so the normal suite never runs them. Settings
(environment variables):

- HF_SCALE_ROWS: rows in the initial source snapshot (default 2,000,000).
- HF_SPARK_MASTER: Spark master (default local[*]).
- HF_SPARK_DRIVER_MEMORY: driver memory (default 8g).
- HF_SPARK_SHUFFLE_PARTITIONS: spark.sql.shuffle.partitions (default 64).
- HF_SCALE_WAREHOUSE: directory for the warehouse and metastore (default: a pytest
  temporary directory). Point it at a disk with room for a few GB.
"""

from __future__ import annotations

import logging
import os
import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path

import pytest
from _pytest.tmpdir import TempPathFactory
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

SCALE_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCALE_DIR.parent / "qa"))  # hf_qa_helpers


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if os.environ.get("HF_SCALE") == "1":
        return
    skip = pytest.mark.skip(reason="scale test: set HF_SCALE=1 to run")
    for item in items:
        if SCALE_DIR in Path(str(item.path)).resolve().parents:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def spark(tmp_path_factory: TempPathFactory) -> Iterator[SparkSession]:
    """A Delta-enabled session sized for millions of rows (overrides the suite's)."""

    base = os.environ.get("HF_SCALE_WAREHOUSE")
    root = (
        Path(tempfile.mkdtemp(prefix="hf_scale_", dir=base))
        if base
        else (tmp_path_factory.mktemp("scale_spark"))
    )
    builder = (
        SparkSession.builder.master(os.environ.get("HF_SPARK_MASTER", "local[*]"))
        .appName("handu-flow Scale Tests")
        .enableHiveSupport()
        .config("spark.driver.memory", os.environ.get("HF_SPARK_DRIVER_MEMORY", "8g"))
        .config(
            "spark.sql.shuffle.partitions",
            os.environ.get("HF_SPARK_SHUFFLE_PARTITIONS", "64"),
        )
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", (root / "spark-warehouse").as_uri())
        .config(
            "javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={root / 'metastore_db'};create=true",
        )
        .config("derby.system.home", str(root))
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


@pytest.fixture(autouse=True, scope="module")
def isolate_scale_loggers() -> Iterator[None]:
    yield
    manager = logging.Logger.manager
    for name in [name for name in manager.loggerDict if name.startswith("HFScale")]:
        logger = logging.getLogger(name)
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()
