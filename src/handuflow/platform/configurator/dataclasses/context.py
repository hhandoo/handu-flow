from dataclasses import dataclass, field

from ....dataclasses.run_snapshot import RunSnapshot
from ....dataclasses.staging_layer import StagingLayerConfiguration
from ...storage import StorageManager, StoragePath
from ..feed_files import FeedFileContents
from .default import DefaultConfiguration
from .load_lease import LoadLeaseConfiguration
from .logging import LoggingConfiguration
from .spark import SparkConfiguration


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
    # The source versions this run pinned before PRE_LOAD (C18), set by the
    # orchestrator with dataclasses.replace. None: no run snapshot, so checks and
    # loads read the latest source version, as before.
    run_snapshot: RunSnapshot | None = None

    def read_feed_file(self, path: StoragePath) -> bytes:
        """Return a feed file's bytes as this run first read them."""

        return self.feed_file_contents.read(self.storage_manager.provider, path)
