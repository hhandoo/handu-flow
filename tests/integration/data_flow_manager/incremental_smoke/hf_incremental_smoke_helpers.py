"""Shared helpers for the smoke tests of the change-feed load types.

APPEND_LOAD, INCREMENTAL_CDC and SCD_TYPE_2 are run against real Delta tables
from the session ``spark`` fixture. Only the ConfigurationContext is a
stand-in, holding the parts a strategy reads.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

from pyspark.sql import SparkSession

from handuflow.data_flow_manager.dataclass.feed_meta import FeedMeta
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.dataclass.load_manifest import LoadManifest
from handuflow.data_flow_manager.dataclass.load_result import LoadResult
from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.dataclasses.address import Address
from handuflow.dataclasses.staging_layer import StagingLayerConfiguration

LOGGER_PREFIX = "HFIncSmoke"
RUN_ID = "run-smoke"
SCHEMA = "id INT, name STRING"


@dataclass
class Rig:
    """One feed's world: a CDF-enabled source, a target and a staging database."""

    spark: SparkSession
    source_db: str
    target_db: str
    staging_db: str
    logger: logging.Logger
    load_type: str = "INCREMENTAL_CDC"

    # ---------------------------------------------------------------- tables

    @property
    def source(self) -> str:
        return f"{self.source_db}.src"

    @property
    def target(self) -> str:
        return f"{self.target_db}.tgt"

    def create_source(self, rows: list[tuple[Any, ...]], schema: str = SCHEMA) -> None:
        """Create the source with the change feed enabled, then insert ``rows``."""

        self.spark.sql(
            f"CREATE TABLE {self.source} ({schema}) USING DELTA "
            "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        if rows:
            self.insert(rows, schema)

    def insert(self, rows: list[tuple[Any, ...]], schema: str = SCHEMA) -> None:
        self.spark.createDataFrame(rows, schema).write.format("delta").mode("append").saveAsTable(
            self.source
        )

    def sql(self, statement: str) -> None:
        self.spark.sql(statement.format(source=self.source, target=self.target))

    def rows(self, table: str, *columns: str, where: str | None = None) -> list[tuple[Any, ...]]:
        frame = self.spark.table(table)
        if where:
            frame = frame.where(where)
        selected = frame.select(*columns) if columns else frame
        return sorted(tuple(row) for row in selected.collect())

    def delta_version(self, table: str) -> int:
        return int(
            self.spark.sql(f"DESCRIBE HISTORY {table}").selectExpr("max(version)").first()[0]
        )

    def property(self, table: str, key: str) -> str | None:
        for row in self.spark.sql(f"SHOW TBLPROPERTIES {table}").collect():
            if row["key"] == key:
                return row["value"]
        return None

    def forget_progress(self, version: int) -> None:
        """Set handuflow.sourceVersion back, as if the last load stopped after its data commit."""

        self.spark.sql(
            f"ALTER TABLE {self.target} SET TBLPROPERTIES ('handuflow.sourceVersion' = '{version}')"
        )

    # -------------------------------------------------------------- the load

    def manifest(self, **feed_specs: Any) -> LoadManifest:
        feed_specs.setdefault("primary_key", "id")
        return LoadManifest(
            feed_meta=FeedMeta(unique_identifier="feed", vacuum_hours=168),
            source_address=Address(None, (self.source_db,), "src", "delta"),
            target_address=Address(None, (self.target_db,), "tgt", "delta"),
            load_type=self.load_type,
            feed_specs=FeedSpecs(**feed_specs),
        )

    def context(self) -> Any:
        return SimpleNamespace(
            run_id=RUN_ID,
            staging_layer=StagingLayerConfiguration(
                catalog=None,
                namespace=(self.staging_db,),
                table_prefix="t_",
                table_suffix="_s",
                format="delta",
            ),
            spark_config=SimpleNamespace(spark=self.spark),
            logging=SimpleNamespace(logger=self.logger),
        )

    def load(self, manifest: LoadManifest | None = None) -> LoadResult:
        """Run one load of ``load_type`` and return its LoadResult."""

        manifest = manifest or self.manifest()
        strategy = STRATEGIES[manifest.load_type](manifest, self.context())
        return strategy.execute()
