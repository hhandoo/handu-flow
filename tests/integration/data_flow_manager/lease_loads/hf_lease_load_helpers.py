"""Helpers for the load strategies under the run's target lease (C30) and snapshot (C18).

Real Spark and Delta tables; only the ConfigurationContext is a stand-in with
the parts a strategy reads, plus ``run_leases`` and ``run_snapshot``.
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
from handuflow.data_flow_manager.lease import RECORD_PREFIX, RunLeases
from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.data_flow_manager.run_snapshot import resolve_snapshot
from handuflow.dataclasses.address import Address
from handuflow.dataclasses.run_snapshot import RunSnapshot
from handuflow.dataclasses.staging_layer import StagingLayerConfiguration
from handuflow.platform.configurator.dataclasses.load_lease import LoadLeaseConfiguration

LOGGER_PREFIX = "HFLeaseLoad"
SCHEMA = "id INT, name STRING"
LOAD_TYPES = ("FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2")
PROGRESS_KEYS = ("handuflow.sourceVersion", "handuflow.loadType", "handuflow.sourceTableId")

# Generous for a loaded machine: a commit can take several seconds there.
SETTINGS = LoadLeaseConfiguration(
    duration_seconds=600,
    wait_seconds=0,
    poll_seconds=1,
    skew_allowance_seconds=0,
    history_window=50,
    commit_margin_seconds=60,
    acquire_margin_seconds=30,
)


@dataclass
class LeaseLoadRig:
    spark: SparkSession
    source_db: str
    target_db: str
    staging_db: str
    logger: logging.Logger

    @property
    def source(self) -> str:
        return f"{self.source_db}.src"

    @property
    def target(self) -> str:
        return f"{self.target_db}.tgt"

    def create_source(self, rows: list[tuple[Any, ...]]) -> None:
        self.spark.sql(
            f"CREATE TABLE {self.source} ({SCHEMA}) USING DELTA "
            "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        self.insert(rows)

    def insert(self, rows: list[tuple[Any, ...]]) -> None:
        self.spark.createDataFrame(rows, SCHEMA).write.format("delta").mode("append").saveAsTable(
            self.source
        )

    def manifest(self, load_type: str) -> LoadManifest:
        return LoadManifest(
            feed_meta=FeedMeta(unique_identifier="feed", vacuum_hours=168),
            source_address=Address(None, (self.source_db,), "src", "delta"),
            target_address=Address(None, (self.target_db,), "tgt", "delta"),
            load_type=load_type,
            feed_specs=FeedSpecs(primary_key="id"),
        )

    def leases(self, run_id: str) -> RunLeases:
        """The run's leases on the target, acquired (the target may still be missing)."""

        return RunLeases(
            self.spark,
            [self.target],
            SETTINGS,
            run_id=run_id,
            system_name="leaseload",
            feeds_by_target={self.target: ["feed"]},
            logger=self.logger,
        ).acquire_all()

    def snapshot(self, load_type: str, run_id: str) -> RunSnapshot:
        return resolve_snapshot(
            self.spark, [self.manifest(load_type)], run_id=run_id, logger=self.logger
        )

    def context(
        self,
        run_id: str,
        *,
        run_leases: RunLeases | None = None,
        run_snapshot: RunSnapshot | None = None,
    ) -> Any:
        return SimpleNamespace(
            run_id=run_id,
            staging_layer=StagingLayerConfiguration(
                catalog=None,
                namespace=(self.staging_db,),
                table_prefix="t_",
                table_suffix="_s",
                format="delta",
            ),
            spark_config=SimpleNamespace(spark=self.spark),
            logging=SimpleNamespace(logger=self.logger),
            run_leases=run_leases,
            run_snapshot=run_snapshot,
        )

    def load(
        self,
        load_type: str,
        run_id: str,
        *,
        run_leases: RunLeases | None = None,
        run_snapshot: RunSnapshot | None = None,
    ) -> LoadResult:
        context = self.context(run_id, run_leases=run_leases, run_snapshot=run_snapshot)
        manifest = self.manifest(load_type)
        return STRATEGIES[load_type](manifest, context).execute()

    def leased_load(self, load_type: str, run_id: str) -> LoadResult:
        """One load the way the orchestrator runs it: acquire, load, release."""

        leases = self.leases(run_id)
        try:
            return self.load(load_type, run_id, run_leases=leases)
        finally:
            leases.release_all()

    # ------------------------------------------------------------ reading

    def rows(self, table: str, *columns: str) -> list[tuple[Any, ...]]:
        frame = self.spark.table(table)
        return sorted(tuple(row) for row in frame.select(*(columns or frame.columns)).collect())

    def properties(self, table: str) -> dict[str, str]:
        return {
            row["key"]: row["value"]
            for row in self.spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
            if row["key"] in PROGRESS_KEYS
        }

    def history(self, table: str) -> list[Any]:
        return self.spark.sql(f"DESCRIBE HISTORY {table}").orderBy("version").collect()

    def latest_version(self, table: str) -> int:
        return int(self.history(table)[-1]["version"])


def is_lease_record(metadata: object) -> bool:
    return str(metadata or "").startswith(RECORD_PREFIX)


def mirror_epoch(metadata: object) -> int | None:
    """The epoch of a fenced data commit's mirror ``handuflow:<run>:<uuid>;lease=<e>``."""

    text = str(metadata or "")
    if text.startswith(RECORD_PREFIX) or ";lease=" not in text:
        return None
    return int(text.rsplit(";lease=", 1)[1])
