"""Shared helpers for the stage 7 (full load) contract tests."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

from pyspark.sql import SparkSession

from handuflow.data_flow_manager.dataclass.custom_selection import CustomSelection
from handuflow.data_flow_manager.dataclass.enforce_schema import EnforceSchema
from handuflow.data_flow_manager.dataclass.feed_meta import FeedMeta
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.dataclass.load_manifest import LoadManifest
from handuflow.data_flow_manager.dataclass.optimize_command import OptimizeCommand
from handuflow.data_flow_manager.dataclass.schema_field import SchemaField
from handuflow.data_flow_manager.load_strategy.full_load import FullLoadStrategy
from handuflow.dataclasses.address import Address
from handuflow.dataclasses.staging_layer import StagingLayerConfiguration

LOGGER_PREFIX = "HFFull"
RUN_ID = "run-0001"
METADATA_COLUMNS = [
    "__x_run_id",
    "__x_row_hash",
    "__x_load_type",
    "__x_ingestion_date",
    "__x_source_version",
]

__all__ = [
    "CustomSelection",
    "EnforceSchema",
    "OptimizeCommand",
    "SchemaField",
]


@dataclass
class Rig:
    """One feed's world: a source, a target and a staging database."""

    spark: SparkSession
    source_db: str
    target_db: str
    staging_db: str
    logger: logging.Logger
    run_id: str = RUN_ID

    # ---------------------------------------------------------------- tables

    @property
    def source(self) -> str:
        return f"{self.source_db}.src"

    @property
    def target(self) -> str:
        return f"{self.target_db}.tgt"

    @property
    def staging(self) -> str:
        """The staging table the load uses for this target, as the framework names it."""

        target = self.manifest().target_address
        return self.context().staging_layer.get_table_identifier(target.namespace_str, target.name)

    def write_source(
        self,
        rows: list[tuple[Any, ...]],
        schema: str = "id INT, name STRING",
        *,
        fmt: str = "delta",
        mode: str = "overwrite",
        files: int = 1,
    ) -> None:
        frame = self.spark.createDataFrame(rows, schema).repartition(files)
        writer = frame.write.format(fmt).mode(mode)
        if fmt == "delta" and mode == "overwrite":
            writer = writer.option("overwriteSchema", "true")
        writer.saveAsTable(self.source)

    def rows(self, table: str, *columns: str) -> list[tuple[Any, ...]]:
        frame = self.spark.table(table)
        selected = frame.select(*columns) if columns else frame
        return sorted(tuple(row) for row in selected.collect())

    def columns(self, table: str) -> list[str]:
        return self.spark.table(table).columns

    def delta_version(self, table: str) -> int:
        return int(
            self.spark.sql(f"DESCRIBE HISTORY {table}").selectExpr("max(version)").first()[0]
        )

    def history(self, table: str) -> list[str]:
        return [row["operation"] for row in self.spark.sql(f"DESCRIBE HISTORY {table}").collect()]

    def property(self, table: str, key: str) -> str | None:
        for row in self.spark.sql(f"SHOW TBLPROPERTIES {table}").collect():
            if row["key"] == key:
                return row["value"]
        return None

    # -------------------------------------------------------------- the load

    def manifest(
        self,
        *,
        source_format: str = "delta",
        catalog: str | None = None,
        **feed_specs: Any,
    ) -> LoadManifest:
        return LoadManifest(
            feed_meta=FeedMeta(unique_identifier="feed", vacuum_hours=168),
            source_address=Address(catalog, (self.source_db,), "src", source_format),
            target_address=Address(catalog, (self.target_db,), "tgt", "delta"),
            load_type="FULL_LOAD",
            feed_specs=FeedSpecs(primary_key="id", **feed_specs),
        )

    def context(self) -> Any:
        return SimpleNamespace(
            run_id=self.run_id,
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

    def load(self, manifest: LoadManifest | None = None) -> Any:
        """Run one full load and return what execute() returned."""

        return FullLoadStrategy(manifest or self.manifest(), self.context()).execute()
