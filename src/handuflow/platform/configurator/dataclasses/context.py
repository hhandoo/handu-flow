from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from ....dataclasses.run_snapshot import RunSnapshot
from ....dataclasses.staging_layer import StagingLayerConfiguration
from ...storage import StorageManager, StoragePath
from ..feed_files import FeedFileContents
from .default import DefaultConfiguration
from .load_lease import LoadLeaseConfiguration
from .logging import LoggingConfiguration
from .outbound import OutboundConfiguration
from .spark import SparkConfiguration

if TYPE_CHECKING:
    from ....data_flow_manager.lease import RunLeases


@dataclass(frozen=True, slots=True)
class ConfigurationContext:
    """Runtime context shared across the framework."""

    run_id: str
    default: DefaultConfiguration
    logging: LoggingConfiguration
    staging_layer: StagingLayerConfiguration
    storage_path: StoragePath
    storage_manager: StorageManager
    spark_config: SparkConfiguration
    list_of_feed_ymls: tuple[StoragePath, ...]
    # The bytes of each listed feed file, read once and shared by validation,
    # the data quality manager and the load manager.
    feed_file_contents: FeedFileContents = field(default_factory=FeedFileContents)
    # [LOAD_LEASE] of config.ini: the lease each run takes on its targets.
    load_lease: LoadLeaseConfiguration = field(default_factory=LoadLeaseConfiguration)
    # [OUTBOUND] of config.ini: where the run writes its load report.
    outbound: OutboundConfiguration = field(default_factory=OutboundConfiguration)
    # The source versions this run pinned before PRE_LOAD (C18), set by the
    # orchestrator with dataclasses.replace. None: no run snapshot, so checks and
    # loads read the latest source version, as before.
    run_snapshot: RunSnapshot | None = None
    # The target leases this run holds (C30), set by the orchestrator after it
    # acquired them. None: the lease is disabled ([LOAD_LEASE] enabled=false) or
    # the loads run outside an orchestrator run; strategies then behave as before.
    run_leases: RunLeases | None = None

    def read_feed_file(self, path: StoragePath) -> bytes:
        """Return a feed file's bytes as this run first read them."""

        return self.feed_file_contents.read(self.storage_manager.provider, path)
